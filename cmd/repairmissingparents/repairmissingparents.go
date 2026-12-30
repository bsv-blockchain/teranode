// Package repairmissingparents rebuilds UTXO-store records that were pruned while a
// child transaction still referenced them (issue 1768), using a healthy peer's asset
// service as the source of truth.
//
// For each missing parent the tool fetches the transaction, its mined-state metadata
// and the per-output spent state from the peer, maps the peer's block hashes to local
// blocks on the current chain, recreates the record as mined, and replays every
// recorded spend with the real spending transaction so the store's UTXO-hash check runs
// against the actual locking script and value.
//
// The run is refused unless our tip is on the peer's main chain both before and after
// the parents are planned, so a peer that is behind this node or on another fork is not
// used.
//
// A record is written only when every stored output has an unambiguous peer state (OK,
// IMMATURE, or SPENT with spending data), the plan agrees with every local unmined child
// of the parent, and every spender's other inputs are already recorded locally, so the
// replay changes nothing outside the rebuilt record. An output is never rebuilt as
// unspent when our chain records it as spent. A parent is refused when the peer names a
// spender that is neither held here nor mined on our chain, or reports as unspent an
// output that no local child spends, because the output was spent here and nothing shows
// by which transaction. A spender that the pruner deleted here is recorded as a deleted child, so a re-broadcast
// of it is refused. A record whose create, replay or read-back fails is deleted again.
// A record that is already present is compared with the peer and reported when it
// differs.
package repairmissingparents

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"io"
	"os"
	"slices"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/urlutil"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	teranode_aerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	utxofactory "github.com/bsv-blockchain/teranode/stores/utxo/factory"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
)

// Options controls one repair run.
type Options struct {
	// PeerURL is the healthy peer's asset service base URL (scheme://host[:port]).
	PeerURL string
	// TxIDs are parent hashes the operator already knows are missing.
	TxIDs []chainhash.Hash
	// Scan walks every unmined transaction in the store and queues any parent it
	// references that is absent.
	Scan bool
	// DryRun prints the plan and writes nothing.
	DryRun bool
	// ForceLive proceeds when the node's FSM is not IDLE.
	ForceLive bool
	// Stdout receives the report. Defaults to os.Stdout.
	Stdout io.Writer
}

// Outcome is the result for one parent record.
type Outcome string

const (
	OutcomeRepaired            Outcome = "repaired"
	OutcomePlanned             Outcome = "planned"
	OutcomeAlreadyPresent      Outcome = "already present"
	OutcomePresentMismatch     Outcome = "present but differs from peer"
	OutcomePeerPruned          Outcome = "peer has pruned it"
	OutcomePeerStateUnusable   Outcome = "peer output state unusable"
	OutcomeChainMismatch       Outcome = "peer block not on our chain"
	OutcomeUnsafeSpender       Outcome = "spender touches outputs outside the repair"
	OutcomeLocalSpendConflict  Outcome = "contradicts a local unmined spend"
	OutcomeUnexplainedSpender  Outcome = "spender unknown here"
	OutcomePrunedSpender       Outcome = "spender pruned here; cannot replay"
	OutcomeInconsistentSpender Outcome = "store records a different spender"
	OutcomeFailed              Outcome = "failed"
)

const (
	statusOK       = "OK"
	statusSpent    = "SPENT"
	statusImmature = "IMMATURE"
	statusNotFound = "NOT_FOUND"
)

// PlannedSpend is one output the peer records as spent.
type PlannedSpend struct {
	Vout    uint32
	Spender chainhash.Hash
	Vin     int
}

// Result is the report line for one parent.
type Result struct {
	Parent       chainhash.Hash
	Outcome      Outcome
	Detail       string
	BlockHeights []uint32
	BlockIDs     []uint32
	Spends       []PlannedSpend
}

// Report is the outcome of a run.
type Report struct {
	// Scanned is the number of unmined transactions walked to find their parents.
	Scanned int
	Results []Result
}

// Failed reports whether any parent ended in a state other than repaired, planned
// or already present.
func (r *Report) Failed() bool {
	for _, res := range r.Results {
		switch res.Outcome {
		case OutcomeRepaired, OutcomePlanned, OutcomeAlreadyPresent:
		default:
			return true
		}
	}

	return false
}

// Write prints the report as a table.
func (r *Report) Write(w io.Writer) {
	writeResults(w, r.Results)

	if r.Scanned > 0 {
		fmt.Fprintf(w, "scanned %d unmined transactions\n", r.Scanned)
	}
}

func writeResults(w io.Writer, results []Result) {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "PARENT\tOUTCOME\tBLOCKS (height->id)\tSPENT OUTPUTS\tDETAIL")

	for _, res := range results {
		blocks := make([]string, 0, len(res.BlockHeights))

		for i, h := range res.BlockHeights {
			if i < len(res.BlockIDs) {
				blocks = append(blocks, fmt.Sprintf("%d->%d", h, res.BlockIDs[i]))
			} else {
				blocks = append(blocks, fmt.Sprintf("%d->?", h))
			}
		}

		spends := make([]string, 0, len(res.Spends))

		for _, s := range res.Spends {
			spends = append(spends, fmt.Sprintf("%d<-%s[%d]", s.Vout, s.Spender.String(), s.Vin))
		}

		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", res.Parent.String(), res.Outcome, strings.Join(blocks, ","), strings.Join(spends, " "), res.Detail)
	}

	_ = tw.Flush()
}

// Repairer performs the repair against a store, a blockchain client and a peer.
type Repairer struct {
	logger        ulogger.Logger
	settings      *settings.Settings
	store         utxo.Store
	chain         blockchain.ClientI
	peer          Peer
	opts          Options
	genesisHeight uint32
	// preserveBlocks is how long a rebuilt parent with local unmined children is kept
	// from pruning, as the pruner keeps the parents of old unmined transactions.
	preserveBlocks uint32
	// localSpends maps each absent parent to the local unmined children that spend
	// its outputs: parent -> vout -> children. A rebuild must agree with them.
	localSpends map[chainhash.Hash]map[uint32][]chainhash.Hash
	// spenderTxs keeps the spenders already loaded, because one transaction can spend
	// outputs of many missing parents. The plans hold the same transactions.
	spenderTxs map[chainhash.Hash]*bt.Tx
	// settleWait bounds how long a create whose outcome is unknown is given to finish
	// before the tool gives up and deletes nothing. It matches the store's own batcher
	// wait, the longest the store can hold a queued write before committing it.
	settleWait time.Duration
	// settleGrace is how long a create that the store reported as ended is given before it
	// is rolled back, so a write that was in doubt at the server has landed.
	settleGrace time.Duration
	// settlePoll is the interval between existence checks while a create settles.
	settlePoll time.Duration
}

const (
	defaultSettlePoll  = 500 * time.Millisecond
	defaultSettleGrace = 10 * time.Second
)

// settleWaitFor mirrors the store's batcher wait: the batch policy's total timeout,
// the overload retry budget and a grace period.
func settleWaitFor(tSettings *settings.Settings) time.Duration {
	d := util.GetAerospikeBatchPolicy(tSettings).TotalTimeout
	if d <= 0 {
		d = 2 * time.Minute
	}

	if tSettings.Aerospike.OverloadRetryMaxElapsed > 0 {
		d += tSettings.Aerospike.OverloadRetryMaxElapsed
	}

	return d + 30*time.Second
}

// NewRepairer wires the dependencies. Run builds them from settings; tests inject mocks.
func NewRepairer(logger ulogger.Logger, tSettings *settings.Settings, store utxo.Store, chain blockchain.ClientI, peer Peer, opts Options) *Repairer {
	if opts.Stdout == nil {
		opts.Stdout = os.Stdout
	}

	return &Repairer{
		logger:        logger,
		settings:      tSettings,
		spenderTxs:    make(map[chainhash.Hash]*bt.Tx),
		store:         store,
		chain:         chain,
		peer:          peer,
		opts:          opts,
		genesisHeight: tSettings.ChainCfgParams.GenesisActivationHeight,

		preserveBlocks: tSettings.UtxoStore.ParentPreservationBlocks,
		settleWait:     settleWaitFor(tSettings),
		settleGrace:    defaultSettleGrace,
		settlePoll:     defaultSettlePoll,
	}
}

// Run builds the store, blockchain client and peer from settings and performs the repair.
// The blockchain service must be running: the tool reads the FSM state and resolves
// block hashes through it.
func Run(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, opts Options) (*Report, error) {
	if opts.PeerURL == "" {
		return nil, errors.NewConfigurationError("a peer asset URL is required (--peer)")
	}

	if err := validatePeerURL(opts.PeerURL); err != nil {
		return nil, err
	}

	if err := requireLaneMigrationOff(tSettings); err != nil {
		return nil, err
	}

	// The clients outlive an interrupt. Otherwise it would close them under the parent that
	// is being written, and the rollback of that parent could not reach the store.
	clientCtx, closeClients := context.WithCancel(context.WithoutCancel(ctx))
	defer closeClients()

	chain, err := blockchain.NewClient(clientCtx, logger, tSettings, "repair-missing-parents")
	if err != nil {
		return nil, errors.NewServiceError("failed to reach the blockchain service; it must be running with the FSM in IDLE", err)
	}

	store, err := utxofactory.NewStore(clientCtx, logger, tSettings, "repair-missing-parents", false)
	if err != nil {
		return nil, errors.NewStorageError("failed to open utxo store", err)
	}

	if err := requirePaginated(tSettings, store); err != nil {
		return nil, err
	}

	return NewRepairer(logger, tSettings, store, chain, NewHTTPPeer(opts.PeerURL, nil), opts).Run(ctx)
}

// requireLaneMigrationOff refuses a run at any lane migration step but off. From
// shadow on, the store installs a lane position source that only a process holding a
// lane lease can feed, and this tool takes none, so every create would fail and every
// parent would be rolled back.
func requireLaneMigrationOff(tSettings *settings.Settings) error {
	if tSettings.UtxoStore.LaneMigration == settings.LaneMigrationOff {
		return nil
	}

	return errors.NewConfigurationError("repair-missing-parents requires utxostore_laneMigration=off, but it is %s: the tool takes no lane lease, so the store cannot give a rebuilt record a lane position. Do not switch a node whose historical lane conversion is complete to off: this tool cannot repair it", tSettings.UtxoStore.LaneMigration)
}

// requireLaneConversionUnfinished refuses a node whose historical lane conversion is
// complete, whatever its setting says now. The rebuilt record would have no lane position,
// and a later start at shadow would trust the conversion over it. The daemon refuses to
// start at off for the same reason. A service too old for the call predates the conversion.
func (r *Repairer) requireLaneConversionUnfinished(ctx context.Context) error {
	finished, err := r.chain.LaneConversionFinished(ctx)

	var unsupported *blockchain.LaneConversionUnsupportedError
	if errors.As(err, &unsupported) {
		return nil
	}

	if err != nil {
		return errors.NewServiceError("failed to read whether the historical lane conversion is complete", err)
	}

	if finished {
		return errors.NewConfigurationError("the historical lane conversion is complete, and this tool cannot give a rebuilt record the lane position that it then needs")
	}

	return nil
}

// plan is everything needed to write one parent, computed before any write.
type plan struct {
	res          Result
	tx           *bt.Tx
	minedInfos   []utxo.MinedBlockInfo
	createHeight uint32
	spenders     []replay
	stale        []*aerospike.Key
	// deletedChildren are the outputs whose spender the pruner deleted here; the
	// spender is added to the record's deletedChildren after the replay.
	deletedChildren []PlannedSpend
}

// replay is one spender whose spends of the parent are written after the create. height is
// that of the spender's block on our chain, or zero when it is unmined here.
type replay struct {
	tx     *bt.Tx
	height uint32
}

// Run plans every parent first, prints the plan, and then writes only the parents
// whose plan succeeded. Nothing is written when Options.DryRun is set.
func (r *Repairer) Run(ctx context.Context) (*Report, error) {
	if err := r.gate(ctx); err != nil {
		return nil, err
	}

	if err := r.requireLaneConversionUnfinished(ctx); err != nil {
		return nil, err
	}

	currentHeight, _, err := r.chain.GetBestHeightAndTime(ctx)
	if err != nil {
		return nil, errors.NewServiceError("failed to read best height", err)
	}

	if err := r.requirePeerOnOurChain(ctx); err != nil {
		return nil, err
	}

	if err := r.store.SetBlockHeight(currentHeight); err != nil {
		return nil, errors.NewStorageError("failed to set store block height", err)
	}

	report := &Report{}

	if r.opts.PeerURL != "" {
		fmt.Fprintf(r.opts.Stdout, "source peer: %s\n", urlutil.RedactString(r.opts.PeerURL))
	}

	if r.opts.DryRun {
		fmt.Fprintln(r.opts.Stdout, "dry run: nothing will be written")
	}

	plans, scanned, err := r.planAll(ctx)
	if err != nil {
		return nil, err
	}

	report.Scanned = scanned

	// The plans rest on what the peer reported while it was read. A peer that moved to
	// another fork in the meantime can have replaced our spender of an output with its own.
	if err := r.requirePeerOnOurChain(ctx); err != nil {
		if errors.Is(err, errors.ErrServiceError) {
			return nil, errors.NewServiceError("could not check again that the peer is on our chain; nothing was written, run the tool again", err)
		}

		return nil, errors.NewProcessingError("the peer left our chain while the parents were planned; nothing was written, run the tool again", err)
	}

	sort.Slice(plans, func(i, j int) bool {
		return plans[i].res.Parent.String() < plans[j].res.Parent.String()
	})

	if !r.opts.DryRun && len(plans) > 0 {
		planned := make([]Result, 0, len(plans))
		for _, p := range plans {
			planned = append(planned, p.res)
		}

		fmt.Fprintln(r.opts.Stdout, "plan:")
		writeResults(r.opts.Stdout, planned)
		fmt.Fprintln(r.opts.Stdout, "result:")
	}

	for _, p := range writeOrder(plans) {
		if !r.opts.DryRun && p.res.Outcome == OutcomePlanned {
			if ctx.Err() != nil {
				p.res.Outcome, p.res.Detail = OutcomeFailed, joinDetail(p.res.Detail, "interrupted before write; nothing written for this parent")
			} else {
				p.res = r.write(ctx, p, currentHeight)
			}
		}
	}

	for _, p := range plans {
		report.Results = append(report.Results, p.res)
	}

	report.Write(r.opts.Stdout)

	return report, nil
}

// writeOrder puts a parent after any of its pruned spenders that this run rebuilds too.
// By then the spender is held here again, and write does not record it as deleted.
func writeOrder(plans []*plan) []*plan {
	pending := make(map[chainhash.Hash]*plan, len(plans))
	for _, p := range plans {
		pending[p.res.Parent] = p
	}

	ordered := make([]*plan, 0, len(plans))

	var visit func(p *plan)

	visit = func(p *plan) {
		if _, ok := pending[p.res.Parent]; !ok {
			return
		}

		delete(pending, p.res.Parent)

		for _, c := range p.deletedChildren {
			if spender, ok := pending[c.Spender]; ok {
				visit(spender)
			}
		}

		ordered = append(ordered, p)
	}

	for _, p := range plans {
		visit(p)
	}

	return ordered
}

// planAll walks the queue of parents and plans each one. A spender that is unmined
// here and references a further absent parent queues that parent too.
func (r *Repairer) planAll(ctx context.Context) ([]*plan, int, error) {
	queue := make([]chainhash.Hash, 0, len(r.opts.TxIDs))
	queued := make(map[chainhash.Hash]struct{}, len(r.opts.TxIDs))

	enqueue := func(h chainhash.Hash) {
		if _, ok := queued[h]; ok {
			return
		}

		queued[h] = struct{}{}
		queue = append(queue, h)
	}

	for _, h := range r.opts.TxIDs {
		enqueue(h)
	}

	// The unmined set is always walked: without it a --txids run cannot see the local
	// children whose spends the rebuilt record must keep. A --scan run looks up every
	// parent and queues the absent ones. A --txids run looks up only the named
	// parents, and walks again for the further parents that a round of planning queues.
	r.localSpends = make(map[chainhash.Hash]map[uint32][]chainhash.Hash)

	var only map[chainhash.Hash]struct{}

	walked := make(map[chainhash.Hash]struct{}, len(r.opts.TxIDs))

	if !r.opts.Scan {
		only = make(map[chainhash.Hash]struct{}, len(r.opts.TxIDs))

		for _, h := range r.opts.TxIDs {
			only[h] = struct{}{}
			walked[h] = struct{}{}
		}
	}

	missing, scanned, err := r.scanUnmined(ctx, only)
	if err != nil {
		return nil, scanned, err
	}

	if r.opts.Scan {
		for _, h := range missing {
			enqueue(h)
		}
	}

	plans := make([]*plan, 0, len(queue))

	// Parents are planned in rounds, so all the parents one round queues share one walk.
	for len(queue) > 0 {
		round := queue
		queue = nil

		fresh := make(map[chainhash.Hash]struct{})

		for _, parent := range round {
			p, more := r.planOne(ctx, parent)
			plans = append(plans, p)

			for _, h := range more {
				enqueue(h)

				if _, done := walked[h]; !done && !r.opts.Scan {
					walked[h] = struct{}{}
					fresh[h] = struct{}{}
				}
			}
		}

		if len(fresh) > 0 {
			if _, _, err := r.scanUnmined(ctx, fresh); err != nil {
				return nil, scanned, err
			}
		}
	}

	return plans, scanned, nil
}

// gate refuses to run against a live node unless ForceLive is set. Block validation
// and the repair would otherwise race on the same records.
func (r *Repairer) gate(ctx context.Context) error {
	state, err := r.chain.GetFSMCurrentState(ctx)
	if err != nil {
		return errors.NewServiceError("failed to read FSM state", err)
	}

	if state == nil {
		return errors.NewServiceError("blockchain service returned no FSM state; cannot confirm the node is IDLE")
	}

	if *state == blockchain.FSMStateIDLE {
		return nil
	}

	if r.opts.ForceLive {
		r.logger.Warnf("[repair-missing-parents] FSM state is %s but --force-live given; proceeding", state.String())
		return nil
	}

	return errors.NewProcessingError("FSM state is %s, expected IDLE; run 'teranode-cli setfsmstate --fsmstate idle' first or pass --force-live", state.String())
}

// requirePeerOnOurChain refuses the run unless our tip is on the peer's main chain. A
// pruned parent has every output spent, so an output the peer reports as unspent is one
// where the peer and this node disagree. When the peer is behind our tip, or follows
// another fork, it can report unspent an output that a block on our chain spends, and
// the rebuilt record would let that output be spent again. It runs before planning and
// again after it, because the peer can reorganise while it is read. The writes make no
// peer calls, and with the FSM IDLE our tip does not move during the run.
func (r *Repairer) requirePeerOnOurChain(ctx context.Context) error {
	header, tipMeta, err := r.chain.GetBestBlockHeader(ctx)
	if err != nil {
		return errors.NewServiceError("failed to read our best block header", err)
	}

	if header == nil || tipMeta == nil {
		return errors.NewServiceError("blockchain service returned no best block header")
	}

	ours := header.Hash()

	theirs, err := r.peer.GetBlockHashAtHeight(ctx, tipMeta.Height)
	if err != nil {
		if errors.Is(err, errors.ErrNotFound) {
			return errors.NewProcessingError("the peer has no block at our tip height %d (%s): it is behind this node, or --peer is not the base URL of an asset service; use a peer at or past our tip", tipMeta.Height, ours.String(), err)
		}

		return errors.NewServiceError("failed to read the peer's block at our tip height %d", tipMeta.Height, err)
	}

	if !theirs.IsEqual(ours) {
		return errors.NewProcessingError("the peer's block at height %d is %s, but our tip is %s: the peer follows another chain; use a peer on this node's chain", tipMeta.Height, theirs.String(), ours.String())
	}

	return nil
}

// scanUnmined returns the parents of unmined transactions that are absent from the
// store, and records in r.localSpends which outputs of each one the children spend.
// When only is not nil, the walk looks up and records only the parents it names, so a
// run for a few parents does not pay a lookup for every parent of every unmined
// transaction.
func (r *Repairer) scanUnmined(ctx context.Context, only map[chainhash.Hash]struct{}) ([]chainhash.Hash, int, error) {
	// The skipping scan returns an unmined record whose inputs cannot be read here (its
	// external file is missing) as a bare hash instead of failing the whole scan.
	openIter := r.store.GetUnminedTxIterator
	if skipper, ok := utxo.As[utxo.MissingExternalSkipper](r.store); ok {
		openIter = skipper.GetUnminedTxIteratorSkippingMissingExternal
	}

	iter, err := openIter()
	if err != nil {
		return nil, 0, errors.NewStorageError("failed to get unmined tx iterator", err)
	}
	defer func() { _ = iter.Close() }()

	checked := make(map[chainhash.Hash]bool)
	missing := make([]chainhash.Hash, 0)
	scanned := 0

	for {
		batch, err := iter.Next(ctx)
		if err != nil {
			return nil, scanned, errors.NewStorageError("failed to iterate unmined transactions", err)
		}

		if batch == nil {
			break
		}

		for _, tx := range batch {
			if tx == nil {
				continue
			}

			inpoints := tx.TxInpoints

			if tx.Skip && tx.Node != nil && inpoints == nil {
				if inpoints, err = r.inpointsFromPeer(ctx, tx.Hash); err != nil {
					return nil, scanned, err
				}
			} else if tx.Skip || inpoints == nil {
				continue
			}

			scanned++

			for i, parent := range inpoints.ParentTxHashes {
				if only != nil {
					if _, wanted := only[parent]; !wanted {
						continue
					}
				}

				present, seen := checked[parent]

				if !seen {
					present, err = r.exists(ctx, parent)
					if err != nil {
						return nil, scanned, err
					}

					checked[parent] = present

					if !present {
						missing = append(missing, parent)
					}
				}

				if present {
					continue
				}

				r.logger.Warnf("[repair-missing-parents] unmined %s references missing parent %s", tx.Hash.String(), parent.String())

				vouts, err := inpoints.GetParentVoutsAtIndex(i)
				if err != nil {
					return nil, scanned, errors.NewProcessingError("inpoints of unmined %s", tx.Hash.String(), err)
				}

				byVout := r.localSpends[parent]
				if byVout == nil {
					byVout = make(map[uint32][]chainhash.Hash)
					r.localSpends[parent] = byVout
				}

				for _, vout := range vouts {
					byVout[vout] = append(byVout[vout], tx.Hash)
				}
			}
		}
	}

	return missing, scanned, nil
}

// inpointsFromPeer reads the inputs of an unmined transaction whose own record here does
// not give them. Its spends must be known: a rebuild that misses one leaves an output
// unspent that a local child spends. So the run stops when the peer cannot supply it.
func (r *Repairer) inpointsFromPeer(ctx context.Context, hash chainhash.Hash) (*subtree.TxInpoints, error) {
	tx, err := r.peer.GetTx(ctx, &hash)
	if err != nil {
		return nil, errors.NewProcessingError("unmined %s has no readable inputs here and the peer did not supply it, so the outputs it spends are unknown", hash.String(), err)
	}

	inpoints, err := subtree.NewTxInpointsFromTx(tx)
	if err != nil {
		return nil, errors.NewProcessingError("inpoints of unmined %s", hash.String(), err)
	}

	return &inpoints, nil
}

// lookup returns the local record for hash, or nil when the store does not hold it.
func (r *Repairer) lookup(ctx context.Context, hash chainhash.Hash, fieldNames ...fields.FieldName) (*meta.Data, error) {
	md, err := r.store.Get(ctx, &hash, fieldNames...)
	if err == nil {
		return md, nil
	}

	if errors.Is(err, errors.ErrTxNotFound) || errors.Is(err, errors.ErrNotFound) {
		return nil, nil
	}

	return nil, errors.NewStorageError("failed to look up %s", hash.String(), err)
}

func (r *Repairer) exists(ctx context.Context, hash chainhash.Hash) (bool, error) {
	md, err := r.lookup(ctx, hash, fields.BlockIDs)
	return md != nil, err
}

// peerView is the peer's account of one parent, checked against our chain.
type peerView struct {
	tx           *bt.Tx
	minedInfos   []utxo.MinedBlockInfo
	createHeight uint32
	// unspent lists the stored outputs that the peer reports as unspent.
	unspent []uint32
}

// readPeer fetches the parent from the peer and fills res with the blocks and spends
// it would be rebuilt with. A non-empty outcome means the parent cannot be rebuilt.
func (r *Repairer) readPeer(ctx context.Context, parent chainhash.Hash, res *Result) (*peerView, Outcome) {
	tx, err := r.peer.GetTx(ctx, &parent)
	if err != nil {
		return nil, r.peerFailure(res, err)
	}

	if !tx.IsExtended() {
		res.Detail = "parent from peer is not extended; cannot rebuild its inputs and fee"
		return nil, OutcomeFailed
	}

	pm, err := r.peer.GetTxMeta(ctx, &parent)
	if err != nil {
		return nil, r.peerFailure(res, err)
	}

	utxos, err := r.peer.GetUTXOs(ctx, &parent)
	if err != nil {
		return nil, r.peerFailure(res, err)
	}

	if len(pm.BlockHeights) == 0 {
		res.Detail = "peer holds the transaction as unmined; nothing to rebuild as a mined parent"
		return nil, OutcomeFailed
	}

	minedInfos, notes, notOnChain, err := r.mapBlocks(ctx, pm)
	if err != nil {
		res.BlockHeights = pm.BlockHeights
		res.Detail = err.Error()

		// Only a definite answer is a mismatch. A transient lookup error or a peer that
		// could not place the transaction is retried by running the tool again.
		if notOnChain {
			return nil, OutcomeChainMismatch
		}

		return nil, OutcomeFailed
	}

	// mapBlocks accepted the main-chain entry, so the index is set and in range. Its
	// height, unlike entry 0, was checked against our chain.
	createHeight := pm.BlockHeights[*pm.MainChainIndex]

	for _, info := range minedInfos {
		res.BlockHeights = append(res.BlockHeights, info.BlockHeight)
		res.BlockIDs = append(res.BlockIDs, info.BlockID)
	}

	res.Detail = strings.Join(notes, "; ")

	spends, unspent, err := r.plannedSpends(tx, utxos, createHeight)
	if err != nil {
		res.Detail = err.Error()
		return nil, OutcomePeerStateUnusable
	}

	res.Spends = spends

	return &peerView{tx: tx, minedInfos: minedInfos, createHeight: createHeight, unspent: unspent}, ""
}

// planOne decides what to do with one parent without writing anything. It returns the
// plan and any further absent parents that unmined spenders reference.
func (r *Repairer) planOne(ctx context.Context, parent chainhash.Hash) (*plan, []chainhash.Hash) {
	p := &plan{res: Result{Parent: parent}}

	present, err := r.exists(ctx, parent)
	if err != nil {
		p.res.Outcome, p.res.Detail = OutcomeFailed, err.Error()
		return p, nil
	}

	view, outcome := r.readPeer(ctx, parent, &p.res)
	if outcome != "" {
		p.res.Outcome = outcome

		if present && outcome == OutcomePeerPruned {
			p.res.Detail = joinDetail(p.res.Detail, "the record is present here but was not compared with a peer; use a peer that still holds it")
		}

		return p, nil
	}

	if !present {
		if err := r.checkLocalSpends(parent, p.res.Spends); err != nil {
			p.res.Outcome, p.res.Detail = OutcomeLocalSpendConflict, err.Error()
			return p, nil
		}
	}

	unheld, unknown, err := r.dropOffChainSpends(ctx, &p.res)
	if err != nil {
		p.res.Outcome, p.res.Detail = OutcomeFailed, err.Error()
		return p, nil
	}

	// A pruned parent had every output spent here. When the peer does not show by which
	// transaction, an output rebuilt unspent could be spent again. A local child that
	// spends such an output was refused above by checkLocalSpends.
	if !present && len(unknown)+len(view.unspent) > 0 {
		p.res.Outcome = OutcomeUnexplainedSpender

		for _, s := range unknown {
			p.res.Detail = joinDetail(p.res.Detail, fmt.Sprintf("output %d is spent by %s at the peer, which is not held here and not on our chain, and no local unmined transaction spends it", s.Vout, s.Spender.String()))
		}

		for _, vout := range view.unspent {
			p.res.Detail = joinDetail(p.res.Detail, fmt.Sprintf("output %d is unspent at the peer, and no local unmined transaction spends it", vout))
		}

		return p, nil
	}

	if present {
		for _, s := range unknown {
			p.res.Detail = joinDetail(p.res.Detail, fmt.Sprintf("output %d is compared as unspent: its spender %s at the peer is not held here and not on our chain", s.Vout, s.Spender.String()))
		}

		// Presence alone proves nothing: an interrupted earlier run can leave a record
		// with outputs unspent that the peer records as spent.
		if err := r.verify(ctx, parent, p.res, len(view.tx.Outputs), false); err != nil {
			p.res.Outcome, p.res.Detail = OutcomePresentMismatch, err.Error()
			return p, nil
		}

		p.res.Outcome = OutcomeAlreadyPresent

		return p, nil
	}

	sp, outcome, err := r.checkSpenders(ctx, view.tx, p.res.Spends, unheld)
	more := sp.more

	if err != nil {
		p.res.Outcome, p.res.Detail = outcome, err.Error()
		return p, more
	}

	for _, d := range sp.deletedChildren {
		p.res.Detail = joinDetail(p.res.Detail, fmt.Sprintf("spender %s of output %d was pruned here; it is recorded as a deleted child unless this run rebuilds it", d.Spender.String(), d.Vout))
	}

	stale, err := r.findStaleChildRecords(parent, len(view.tx.Outputs))
	if err != nil {
		p.res.Outcome, p.res.Detail = OutcomeFailed, err.Error()
		return p, more
	}

	if len(stale) > 0 {
		verb := "removed"
		if r.opts.DryRun {
			verb = "would be removed"
		}

		p.res.Detail = joinDetail(p.res.Detail, fmt.Sprintf("%d stale pagination record(s) %s before rebuild", len(stale), verb))
	}

	p.res.Outcome = OutcomePlanned
	p.tx = view.tx
	p.minedInfos = view.minedInfos
	p.createHeight = view.createHeight
	p.spenders = sp.replay
	p.deletedChildren = sp.deletedChildren
	p.stale = stale

	return p, more
}

// write creates the parent, replays its spends and reads it back. Any failure after
// the create deletes the record again, so a rerun never finds a partial rebuild.
func (r *Repairer) write(ctx context.Context, p *plan, currentHeight uint32) Result {
	res := p.res
	parent := res.Parent

	if err := r.deleteStaleChildRecords(p.stale); err != nil {
		res.Outcome, res.Detail = OutcomeFailed, err.Error()
		return res
	}

	// WithCreateOnly: the parent's own inputs were spent long ago and its parents may be
	// legitimately pruned; only the record itself is rebuilt. The coinbase flag is
	// derived from the transaction by the store, never taken from the peer.
	createOpts := []utxo.CreateOption{
		utxo.WithCreateOnly(),
		utxo.WithMinedBlockInfo(p.minedInfos...),
		utxo.WithTXID(&parent),
	}

	// fail records the failure and rolls the record back.
	fail := func(outcome Outcome, format string, args ...any) Result {
		res.Outcome, res.Detail = outcome, fmt.Sprintf(format, args...)
		return r.rollback(ctx, res, len(p.tx.Outputs))
	}

	// The create runs detached from the caller's cancellation: an interrupt stops the run
	// between parents, and a create cut short would leave a write queued in the store
	// that the tool cannot see finish.
	if _, _, err := r.store.SpendAndCreate(context.WithoutCancel(ctx), p.tx, p.createHeight, createOpts...); err != nil {
		// The record was absent when planned, so ErrTxExists means something else wrote
		// it since; it is not ours to delete. Any other error may still have landed the
		// write (a batcher-wait timeout or a cancelled context completes it later, and a
		// paginated create can leave some records), so it is rolled back.
		if errors.Is(err, errors.ErrTxExists) {
			res.Outcome, res.Detail = OutcomeFailed, fmt.Sprintf("create: %v", err)
			return res
		}

		if utxo.IsCreateOutcomeUnknown(err) {
			res.Outcome, res.Detail = OutcomeFailed, fmt.Sprintf("create: %v", err)
			return r.rollbackUnknownCreate(ctx, res, len(p.tx.Outputs), createStillQueued(err))
		}

		return fail(OutcomeFailed, "create: %v", err)
	}

	for _, spender := range p.spenders {
		// The spend height decides later whether a re-broadcast of a pruned spender is
		// refused as history (utxo.IsHistoricalSpend), so a mined spender is replayed at the
		// height of its block. Stamping it with our tip would make an old spend look young.
		height := spender.height
		if height == 0 {
			height = currentHeight
		}

		// WithSpendOnly spends every input of the spender. checkSpenders proved that each
		// input outside this parent is already recorded as spent by this spender (an
		// idempotent re-spend) or belongs to an absent parent of a spender we hold (the
		// store's already-blessed fallback), so only this parent's outputs change.
		_, _, err := r.store.SpendAndCreate(ctx, spender.tx, height, utxo.WithSpendOnly())
		if err == nil {
			continue
		}

		outcome := OutcomeFailed
		if errors.Is(err, errors.ErrSpent) {
			outcome = OutcomeInconsistentSpender
		}

		return fail(outcome, "spend by %s: %v", spender.tx.TxID(), err)
	}

	deleted := make([]PlannedSpend, 0, len(p.deletedChildren))

	for _, c := range p.deletedChildren {
		held, err := r.exists(ctx, c.Spender)
		if err != nil {
			return fail(OutcomeFailed, "deleted children: %v", err)
		}

		if held {
			res.Detail = joinDetail(res.Detail, fmt.Sprintf("spender %s was rebuilt in this run and is not recorded as a deleted child", c.Spender.String()))
			continue
		}

		deleted = append(deleted, c)
	}

	if err := r.markDeletedChildren(parent, deleted); err != nil {
		return fail(OutcomeFailed, "deleted children: %v", err)
	}

	if err := r.verify(ctx, parent, res, len(p.tx.Outputs), true); err != nil {
		return fail(OutcomeFailed, "verify: %v", err)
	}

	// A parent with local unmined children gets a delete-at-height as soon as all its
	// outputs are spent, now or later, and would re-enter the race with the pruner that
	// removed it. Preserve it the way the pruner preserves the parents of old unmined
	// transactions.
	if len(r.localSpends[parent]) > 0 {
		until := currentHeight + r.preserveBlocks

		note, err := r.preserve(ctx, parent, until)
		if err != nil {
			return fail(OutcomeFailed, "preserve: %v", err)
		}

		res.Detail = joinDetail(res.Detail, note)
	}

	res.Outcome = OutcomeRepaired

	return res
}

// preserve keeps the parent from pruning until the given height and returns the report
// note. The store's preserve writes only to a record that already has a delete-at-height,
// which the last replayed spend sets, and reports no error when it skips one. On Aerospike
// the bin is therefore read back, set directly when it is missing, and read back again.
// Any other store offers no way to check, so the note claims only the request.
func (r *Repairer) preserve(ctx context.Context, parent chainhash.Hash, until uint32) (string, error) {
	if err := r.store.PreserveTransactions(ctx, []chainhash.Hash{parent}, until); err != nil {
		return "", err
	}

	ps, ok := r.paginated()
	if !ok {
		return fmt.Sprintf("preservation requested until height %d; this store skips a parent that is not fully spent", until), nil
	}

	key, aErr := aerospike.NewKey(ps.GetNamespace(), ps.GetName(), parent[:])
	if aErr != nil {
		return "", errors.NewProcessingError("record key for %s", parent.String(), aErr)
	}

	preserved := func() (bool, error) {
		rec, aErr := ps.GetClient().Get(util.GetAerospikeReadPolicy(r.settings), key, fields.PreserveUntil.String())
		if aErr != nil {
			return false, errors.NewStorageError("read back preserveUntil", aErr)
		}

		got, _ := rec.Bins[fields.PreserveUntil.String()].(int)

		return got == int(until), nil
	}

	done, err := preserved()
	if err != nil {
		return "", err
	}

	if !done {
		if _, aErr := ps.GetClient().Execute(util.GetAerospikeWritePolicy(r.settings, 0), key, teranode_aerospike.LuaPackage, "preserveUntil", aerospike.NewIntegerValue(int(until))); aErr != nil {
			return "", errors.NewStorageError("set preserveUntil", aErr)
		}

		if done, err = preserved(); err != nil {
			return "", err
		}

		if !done {
			return "", errors.NewStorageError("preserveUntil is not %d after the write", until)
		}
	}

	return fmt.Sprintf("preserved until height %d", until), nil
}

// rollbackTimeout bounds the rollback, which runs on a context detached from the
// caller's: a cancelled caller context is one of the failures it must clean up after.
const rollbackTimeout = 30 * time.Second

// rollback deletes a parent whose rebuild failed after the create, including any
// pagination records, and records the result in res.Detail. DeleteComplete finds the
// pagination records through the master, so records a failed create wrote without
// its master are swept separately.
func (r *Repairer) rollback(ctx context.Context, res Result, outputs int) Result {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
	defer cancel()

	err := r.store.DeleteComplete(ctx, &res.Parent)
	if err == nil {
		var orphans []*aerospike.Key

		orphans, err = r.findStaleChildRecords(res.Parent, outputs)
		if err == nil {
			err = r.deleteStaleChildRecords(orphans)
		}
	}

	if err != nil {
		r.logger.Errorf("[repair-missing-parents] %s: rollback failed, record left partial: %v", res.Parent.String(), err)
		res.Detail = joinDetail(res.Detail, fmt.Sprintf("ROLLBACK FAILED, record left partial: %v", err))

		return res
	}

	res.Detail = joinDetail(res.Detail, "record rolled back")

	return res
}

// createStillQueued reports whether a create that returned an unknown outcome may still be
// waiting in the store's batcher. Only a caller that stopped waiting leaves one there: a
// context error or the batcher-wait timeout. Any other unknown outcome is the result of a
// create the store has ended, so nothing more is written for it.
func createStillQueued(err error) bool {
	return errors.IsContextError(err) || errors.Is(err, errors.ErrServiceUnavailable)
}

// settleCreate waits until the create for parent has finished or settleWait has passed.
// A paginated create writes its child records first and clears the master's creating flag
// last, so a create is finished when the master exists and the flag is clear.
//
// A queued create that has not reached that state may still write. One that the store has
// ended can leave the flag set for good, or no master at all, so after settleGrace it
// counts as finished as well, unless a creation lock shows that another attempt may be
// writing the records. It returns whether the create finished and the last lookup error,
// if the last lookup failed.
func (r *Repairer) settleCreate(ctx context.Context, parent chainhash.Hash, queued bool) (bool, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.settleWait)
	defer cancel()

	ticker := time.NewTicker(r.settlePoll)
	defer ticker.Stop()

	start := time.Now()

	for {
		md, err := r.lookup(ctx, parent, fields.BlockIDs, fields.Creating)
		if err == nil && md != nil && !md.Creating {
			return true, nil
		}

		if err == nil && !queued && time.Since(start) >= r.settleGrace {
			var locked bool

			if locked, err = r.creationLocked(parent); err == nil && !locked {
				return true, nil
			}
		}

		select {
		case <-ctx.Done():
			return false, err
		case <-ticker.C:
		}
	}
}

// creationLocked reports whether the store's creation lock for parent is held. Only the
// Aerospike store has one.
func (r *Repairer) creationLocked(parent chainhash.Hash) (bool, error) {
	ps, ok := r.paginated()
	if !ok {
		return false, nil
	}

	key, aErr := aerospike.NewKey(ps.GetNamespace(), ps.GetName(), uaerospike.CalculateKeySourceInternal(&parent, teranode_aerospike.LockRecordIndex))
	if aErr != nil {
		return false, errors.NewProcessingError("creation lock key for %s", parent.String(), aErr)
	}

	locked, aErr := ps.GetClient().Exists(util.GetAerospikeReadPolicy(r.settings), key)
	if aErr != nil {
		return false, errors.NewStorageError("check the creation lock of %s", parent.String(), aErr)
	}

	return locked, nil
}

// rollbackUnknownCreate rolls back a parent whose create returned with an unknown
// outcome. It deletes nothing until the create has finished (settleCreate). A delete that
// runs before a queued write lands finds nothing, and the record then appears afterwards
// with every output unspent. A delete that runs while a paginated create is still writing
// its child records leaves child records that land after it, with their creating flag
// cleared and every output unspent. When the create is not seen to finish inside
// settleWait, the tool does not guess: it reports the create as in flight and leaves
// the store alone. It confirms the record is gone before it reports a rollback.
func (r *Repairer) rollbackUnknownCreate(ctx context.Context, res Result, outputs int, queued bool) Result {
	fmt.Fprintf(r.opts.Stdout, "create of %s has an unknown outcome; waiting up to %s for the write to finish\n", res.Parent.String(), r.settleWait)

	finished, lookupErr := r.settleCreate(ctx, res.Parent, queued)
	if !finished {
		detail := "CREATE STILL IN FLIGHT, nothing deleted: the store may still write this record, with every output unspent; do not start the node, wait for the store to go quiet and rerun with --txids to check"
		if lookupErr != nil {
			detail = fmt.Sprintf("%s (last lookup failed: %v)", detail, lookupErr)
		}

		res.Detail = joinDetail(res.Detail, detail)

		return res
	}

	res = r.rollback(ctx, res, outputs)
	if strings.Contains(res.Detail, "ROLLBACK FAILED") {
		return res
	}

	checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
	defer cancel()

	found, err := r.exists(checkCtx, res.Parent)

	switch {
	case err != nil:
		res.Detail = strings.Replace(res.Detail, "record rolled back", "rollback not confirmed", 1)
		res.Detail = joinDetail(res.Detail, fmt.Sprintf("ROLLBACK UNCONFIRMED, could not check the record after the delete: %v; rerun with --txids to check", err))
	case found:
		res.Detail = strings.Replace(res.Detail, "record rolled back", "rollback incomplete", 1)
		res.Detail = joinDetail(res.Detail, "ROLLBACK FAILED, record present after the delete; rerun with --txids to check")
	}

	return res
}

func joinDetail(a, b string) string {
	if a == "" {
		return b
	}

	return a + "; " + b
}

func (r *Repairer) peerFailure(res *Result, err error) Outcome {
	res.Detail = err.Error()

	if errors.Is(err, errors.ErrNotFound) {
		return OutcomePeerPruned
	}

	return OutcomeFailed
}

// mapBlocks resolves the peer's blocks to local blocks on our current chain. The block
// the peer marks as its main-chain entry must exist here at the same height, be valid
// and be on our current chain, or the parent is not rebuilt: a peer on a different
// chain cannot inject its block IDs. Other entries (fork blocks) are kept only when
// they meet the same test and are dropped otherwise, so every entry written is
// genuinely on the longest chain. It returns notes on dropped entries.
//
// notOnChain reports that the error is a definite answer: the peer's main-chain block
// is unknown here, invalid, or not on our current chain. Any other error leaves the
// question open.
func (r *Repairer) mapBlocks(ctx context.Context, pm *peerTxMeta) (infos []utxo.MinedBlockInfo, notes []string, notOnChain bool, err error) {
	n := len(pm.BlockHeights)

	if len(pm.BlockHashes) != n || len(pm.SubtreeIdxs) != n {
		return nil, nil, false, errors.NewProcessingError("peer returned %d block hashes and %d subtree indexes for %d heights", len(pm.BlockHashes), len(pm.SubtreeIdxs), n)
	}

	if pm.MainChainIndex == nil {
		return nil, nil, false, errors.NewProcessingError("peer did not report mainChainIndex; it is too old to use as a source")
	}

	mainIdx := *pm.MainChainIndex
	if mainIdx < 0 || mainIdx >= n {
		return nil, nil, false, errors.NewProcessingError("peer could not place the transaction on its main chain (mainChainIndex %d)", mainIdx)
	}

	if pm.BlockHashes[mainIdx] == "" {
		return nil, nil, false, errors.NewProcessingError("peer could not resolve its main-chain block at height %d", pm.BlockHeights[mainIdx])
	}

	infos = make([]utxo.MinedBlockInfo, 0, n)
	notes = make([]string, 0)

	for i, height := range pm.BlockHeights {
		if pm.SubtreeIdxs[i] < 0 {
			return nil, nil, false, errors.NewProcessingError("peer returned subtree index %d at height %d", pm.SubtreeIdxs[i], height)
		}

		info, reason, err := r.resolveBlock(ctx, pm.BlockHashes[i], height, pm.SubtreeIdxs[i])
		if err != nil {
			return nil, nil, false, err
		}

		if reason != "" {
			if i == mainIdx {
				return nil, nil, true, errors.NewProcessingError("peer's main-chain block at height %d: %s", height, reason)
			}

			notes = append(notes, fmt.Sprintf("dropped peer block at height %d: %s", height, reason))

			continue
		}

		subtreeHash := ""
		if len(pm.SubtreeHashes) == n {
			subtreeHash = pm.SubtreeHashes[i]
		}

		if err := r.checkSubtree(ctx, pm.BlockHashes[i], pm.SubtreeIdxs[i], subtreeHash); err != nil {
			return nil, nil, false, err
		}

		infos = append(infos, *info)
	}

	return infos, notes, false, nil
}

// checkSubtree checks the subtree the peer places the transaction in against our own copy
// of the block: the index must exist, and the hash, when the peer gives one, must match.
// It does not prove that the subtree contains the transaction. Nothing can be checked for a
// block stored without subtrees: the seeder stores every block below its snapshot so, and
// a block that holds only its coinbase has none.
func (r *Repairer) checkSubtree(ctx context.Context, hashStr string, subtreeIdx int, subtreeHash string) error {
	blockHash, err := chainhash.NewHashFromStr(hashStr)
	if err != nil {
		return errors.NewProcessingError("peer block hash %q", hashStr, err)
	}

	block, err := r.chain.GetBlock(ctx, blockHash)
	if err != nil {
		return errors.NewServiceError("read block %s", blockHash.String(), err)
	}

	if len(block.Subtrees) == 0 {
		return nil
	}

	if subtreeIdx >= len(block.Subtrees) {
		return errors.NewProcessingError("block %s has %d subtrees here, peer says the transaction is in subtree %d", blockHash.String(), len(block.Subtrees), subtreeIdx)
	}

	if subtreeHash != "" && block.Subtrees[subtreeIdx].String() != subtreeHash {
		return errors.NewProcessingError("subtree %d of block %s is %s here, peer says %q", subtreeIdx, blockHash.String(), block.Subtrees[subtreeIdx].String(), subtreeHash)
	}

	return nil
}

// resolveBlock maps one peer block to a local block on our current chain. A non-empty
// reason means the block is not usable; an error means the peer data is inconsistent.
func (r *Repairer) resolveBlock(ctx context.Context, hashStr string, height uint32, subtreeIdx int) (*utxo.MinedBlockInfo, string, error) {
	if hashStr == "" {
		return nil, "peer could not resolve the block hash", nil
	}

	blockHash, err := chainhash.NewHashFromStr(hashStr)
	if err != nil {
		return nil, "", errors.NewProcessingError("peer block hash %q at height %d", hashStr, height, err)
	}

	_, bm, err := r.chain.GetBlockHeader(ctx, blockHash)
	if errors.Is(err, errors.ErrBlockNotFound) || errors.Is(err, errors.ErrNotFound) || (err == nil && bm == nil) {
		return nil, fmt.Sprintf("block %s is not in our blockchain", blockHash.String()), nil
	}

	if err != nil {
		return nil, "", errors.NewServiceError("look up block %s", blockHash.String(), err)
	}

	if bm.Height != height {
		return nil, "", errors.NewProcessingError("peer block %s is at height %d here, peer says %d", blockHash.String(), bm.Height, height)
	}

	if bm.Invalid {
		return nil, fmt.Sprintf("block %s is marked invalid here", blockHash.String()), nil
	}

	onChain, err := r.chain.CheckBlockIsInCurrentChain(ctx, []uint32{bm.ID})
	if err != nil {
		return nil, "", errors.NewServiceError("check block %s is on our current chain", blockHash.String(), err)
	}

	if !onChain {
		return nil, fmt.Sprintf("block %s is not on our current chain", blockHash.String()), nil
	}

	return &utxo.MinedBlockInfo{BlockID: bm.ID, BlockHeight: height, SubtreeIdx: subtreeIdx, OnLongestChain: true}, "", nil
}

// plannedSpends checks the peer's per-output state and returns the outputs it records
// as spent and the stored outputs it reports as unspent. Every output must appear exactly
// once. A stored output is accepted as unspent only on OK or IMMATURE and as spent only on
// SPENT with spending data; any other state (FROZEN, CONFLICTING, LOCKED, or NOT_FOUND,
// which the asset service also reports when its own lookup fails) aborts the parent. An
// output the store never keeps as a UTXO (provably unspendable) may be OK or NOT_FOUND.
func (r *Repairer) plannedSpends(tx *bt.Tx, utxos []peerUTXO, createHeight uint32) ([]PlannedSpend, []uint32, error) {
	if len(utxos) != len(tx.Outputs) {
		return nil, nil, errors.NewProcessingError("peer returned state for %d outputs, transaction has %d", len(utxos), len(tx.Outputs))
	}

	byVout := make([]*peerUTXO, len(tx.Outputs))

	for i := range utxos {
		u := &utxos[i]

		if int(u.Vout) >= len(tx.Outputs) || byVout[u.Vout] != nil {
			return nil, nil, errors.NewProcessingError("peer returned a duplicate or out-of-range output %d", u.Vout)
		}

		byVout[u.Vout] = u
	}

	spends := make([]PlannedSpend, 0)
	problems := make([]string, 0)

	var unspent []uint32

	for vout, u := range byVout {
		stored := utxo.ShouldStoreOutputAsUTXO(tx.Outputs[vout], createHeight, r.genesisHeight)

		switch {
		case !stored && (u.Status == statusOK || u.Status == statusNotFound):
		case !stored:
			problems = append(problems, fmt.Sprintf("output %d is unspendable but peer reports %q", vout, u.Status))
		case u.Status == statusOK || u.Status == statusImmature:
			unspent = append(unspent, u.Vout)
		case u.Status == statusSpent && u.SpendingData != nil && u.SpendingData.TxID != nil:
			spends = append(spends, PlannedSpend{Vout: u.Vout, Spender: *u.SpendingData.TxID, Vin: u.SpendingData.Vin})
		case u.Status == statusSpent:
			problems = append(problems, fmt.Sprintf("output %d is SPENT without spending data", vout))
		default:
			problems = append(problems, fmt.Sprintf("output %d is %q", vout, u.Status))
		}
	}

	if len(problems) > 0 {
		return nil, nil, errors.NewProcessingError("peer output state: %s", strings.Join(problems, ", "))
	}

	return spends, unspent, nil
}

// dropOffChainSpends removes from res.Spends every spend whose spender is not held here
// and not mined on our current chain, and returns those spends. Our node never accepted
// such a spender. A present record is right to hold the output as unspent: a block that
// mines the spender later writes the spend through validation. An absent parent had the
// output spent here, by a transaction that this does not reveal, so it is not rebuilt.
// Replaying the peer's spender instead would record one this store does not contain,
// which breaks conflict resolution when our chain mines a competitor. The map holds the
// height of the block on our chain that mined each kept spender that is not held here.
func (r *Repairer) dropOffChainSpends(ctx context.Context, res *Result) (map[chainhash.Hash]uint32, []PlannedSpend, error) {
	dropped := make(map[chainhash.Hash]bool)
	unheld := make(map[chainhash.Hash]uint32)

	for _, s := range res.Spends {
		if _, seen := dropped[s.Spender]; seen {
			continue
		}

		local, err := r.lookup(ctx, s.Spender, fields.BlockIDs)
		if err != nil {
			return nil, nil, err
		}

		if local != nil {
			dropped[s.Spender] = false
			continue
		}

		height, onChain, err := r.spenderOnOurChain(ctx, s.Spender)
		if err != nil {
			return nil, nil, err
		}

		dropped[s.Spender] = !onChain

		if onChain {
			unheld[s.Spender] = height
		}
	}

	kept := make([]PlannedSpend, 0, len(res.Spends))

	var unknown []PlannedSpend

	for _, s := range res.Spends {
		if !dropped[s.Spender] {
			kept = append(kept, s)
			continue
		}

		unknown = append(unknown, s)
	}

	res.Spends = kept

	return unheld, unknown, nil
}

// spenderOnOurChain asks the peer where the spender is mined and checks every block it
// reports against our current chain. The spender is on our chain when any one of those
// blocks is, whatever the peer's own main chain says: the peer may have it on a
// different branch from ours as well. A spender the peer holds as unmined, or whose
// reported blocks are all unknown, invalid or off our chain here, is not on our chain.
// A block the peer could not name, or a lookup that fails, leaves the question open
// unless another block is on our chain, and is an error, because a wrong "no" would
// rebuild a spent output as unspent. It returns the height of the block on our chain.
func (r *Repairer) spenderOnOurChain(ctx context.Context, spender chainhash.Hash) (uint32, bool, error) {
	pm, err := r.peer.GetTxMeta(ctx, &spender)
	if err != nil {
		return 0, false, errors.NewProcessingError("txmeta of spender %s", spender.String(), err)
	}

	n := len(pm.BlockHeights)
	if n == 0 {
		return 0, false, nil
	}

	if len(pm.BlockHashes) != n {
		return 0, false, errors.NewProcessingError("cannot place spender %s on a chain: peer returned %d block hashes for %d heights", spender.String(), len(pm.BlockHashes), n)
	}

	var undetermined []string

	if pm.MainChainIndex == nil || *pm.MainChainIndex < 0 || *pm.MainChainIndex >= n {
		undetermined = append(undetermined, "the peer could not place the spender on its main chain")
	}

	for i, height := range pm.BlockHeights {
		if pm.BlockHashes[i] == "" {
			undetermined = append(undetermined, fmt.Sprintf("the peer could not name its block at height %d", height))
			continue
		}

		info, reason, err := r.resolveBlock(ctx, pm.BlockHashes[i], height, 0)
		if err != nil {
			undetermined = append(undetermined, err.Error())
			continue
		}

		if reason == "" && info != nil {
			return info.BlockHeight, true, nil
		}
	}

	if len(undetermined) > 0 {
		return 0, false, errors.NewProcessingError("cannot place spender %s on a chain: %s", spender.String(), strings.Join(undetermined, "; "))
	}

	return 0, false, nil
}

// minedHeight returns the height of the block on our current chain that mined a spender
// held here, or zero when none of its blocks is on our chain.
func (r *Repairer) minedHeight(ctx context.Context, spender chainhash.Hash, local *meta.Data) (uint32, error) {
	if len(local.BlockHeights) != len(local.BlockIDs) {
		return 0, errors.NewProcessingError("spender %s is stored with %d block heights for %d blocks", spender.String(), len(local.BlockHeights), len(local.BlockIDs))
	}

	for i, id := range local.BlockIDs {
		onChain, err := r.chain.CheckBlockIsInCurrentChain(ctx, []uint32{id})
		if err != nil {
			return 0, errors.NewServiceError("check block %d of spender %s is on our current chain", id, spender.String(), err)
		}

		if onChain {
			return local.BlockHeights[i], nil
		}
	}

	return 0, nil
}

// spenderPlan is how the spenders of one parent are written.
type spenderPlan struct {
	replay          []replay
	deletedChildren []PlannedSpend
	more            []chainhash.Hash
}

// spenderTx returns a spender from the peer, or from the local store when the peer has
// pruned a spender that this node still holds.
func (r *Repairer) spenderTx(ctx context.Context, spender chainhash.Hash) (*bt.Tx, error) {
	if tx, ok := r.spenderTxs[spender]; ok {
		return tx, nil
	}

	tx, err := r.peer.GetTx(ctx, &spender)
	if errors.Is(err, errors.ErrNotFound) {
		local, lookupErr := r.lookup(ctx, spender, fields.Tx)
		if lookupErr != nil {
			return nil, lookupErr
		}

		// A record from a UTXO-set snapshot has nil outputs, and hashing it panics.
		if local.TxIsSerializable() && local.Tx.TxIDChainHash().IsEqual(&spender) {
			tx, err = local.Tx, nil
		}
	}

	if err != nil {
		return nil, err
	}

	r.spenderTxs[spender] = tx

	return tx, nil
}

// checkSpenders loads each distinct spender and proves that replaying it
// changes nothing outside this parent. Each spender input on this parent must match the
// plan. Every other input must already be recorded here as spent by this spender at
// that vin, or belong to an absent parent of a spender we hold, which the store's
// already-blessed fallback skips without a write. An absent parent of a spender that is
// unmined here is a further hole and is returned for queueing; one of a mined spender
// was pruned by design and is ignored.
//
// A spender that is not held here reaches this point only when it is mined on our
// chain (dropOffChainSpends removed the rest), so the pruner deleted it. Its spend is
// replayed and it is recorded as a deleted child, so a re-broadcast of it is refused
// whatever the age of the spend. That is possible only when every input of it is on
// this parent: on a surviving other parent the store refuses the re-spend of a deleted
// child, and on a pruned one it cannot find the parent. Such a parent is refused.
func (r *Repairer) checkSpenders(ctx context.Context, parentTx *bt.Tx, spends []PlannedSpend, unheld map[chainhash.Hash]uint32) (spenderPlan, Outcome, error) {
	parent := *parentTx.TxIDChainHash()
	sp := spenderPlan{more: make([]chainhash.Hash, 0)}

	planned := make(map[uint32]PlannedSpend, len(spends))
	perSpender := make(map[chainhash.Hash]int, len(spends))

	for _, s := range spends {
		planned[s.Vout] = s
		perSpender[s.Spender]++
	}

	seen := make(map[chainhash.Hash]struct{}, len(spends))

	for _, s := range spends {
		if _, ok := seen[s.Spender]; ok {
			continue
		}

		seen[s.Spender] = struct{}{}

		spenderHash := s.Spender

		tx, err := r.spenderTx(ctx, spenderHash)
		if err != nil {
			return sp, OutcomeFailed, errors.NewProcessingError("spender %s of output %d", spenderHash.String(), s.Vout, err)
		}

		if !tx.IsExtended() {
			return sp, OutcomeFailed, errors.NewProcessingError("spender %s is not extended; cannot compute utxo hashes", spenderHash.String())
		}

		local, err := r.lookup(ctx, spenderHash, fields.BlockIDs, fields.BlockHeights, fields.Conflicting)
		if err != nil {
			return sp, OutcomeFailed, err
		}

		if local != nil && local.Conflicting {
			return sp, OutcomeLocalSpendConflict, errors.NewProcessingError("spender %s of output %d is held here as conflicting; another spender won on our chain, so its spend is not replayed", spenderHash.String(), s.Vout)
		}

		height := unheld[spenderHash]

		if local != nil {
			height, err = r.minedHeight(ctx, spenderHash, local)
			if err != nil {
				return sp, OutcomeFailed, err
			}
		} else {
			if outcome, err := r.checkPrunedSpender(parent, spenderHash, tx); err != nil {
				return sp, outcome, err
			}

			for _, ps := range spends {
				if ps.Spender.IsEqual(&spenderHash) {
					sp.deletedChildren = append(sp.deletedChildren, ps)
				}
			}
		}

		matched := 0

		for vin, in := range tx.Inputs {
			prev := *in.PreviousTxIDChainHash()

			if prev.IsEqual(&parent) {
				ps, ok := planned[in.PreviousTxOutIndex]
				if !ok || !ps.Spender.IsEqual(&spenderHash) || ps.Vin != vin {
					return sp, OutcomeUnsafeSpender, errors.NewProcessingError("spender %s input %d spends output %d, which the peer does not record as spent by it there", spenderHash.String(), vin, in.PreviousTxOutIndex)
				}

				// The txid does not cover the extended input data. A spender whose input
				// disagrees with the parent's output would fail the store's hash check, and
				// the store's rollback of that failure would unspend this spender's other,
				// already-recorded inputs.
				out := parentTx.Outputs[in.PreviousTxOutIndex]
				if in.PreviousTxSatoshis != out.Satoshis || in.PreviousTxScript == nil || !bytes.Equal(*in.PreviousTxScript, *out.LockingScript) {
					return sp, OutcomeUnsafeSpender, errors.NewProcessingError("spender %s input %d carries a locking script or value that differs from parent output %d", spenderHash.String(), vin, in.PreviousTxOutIndex)
				}

				matched++

				continue
			}

			absent, err := r.checkOtherInput(ctx, spenderHash, vin, in)
			if err != nil {
				return sp, OutcomeUnsafeSpender, err
			}

			// local is non-nil here: checkPrunedSpender refused any unheld spender
			// with an input outside this parent.
			if absent && len(local.BlockIDs) == 0 {
				sp.more = append(sp.more, prev)
			}
		}

		// Every input on this parent matched a distinct planned spend; a planned spend
		// left over is one this spender does not make.
		if matched != perSpender[spenderHash] {
			return sp, OutcomeUnsafeSpender, errors.NewProcessingError("peer records %d outputs as spent by %s, but it spends %d of them", perSpender[spenderHash], spenderHash.String(), matched)
		}

		sp.replay = append(sp.replay, replay{tx: tx, height: height})
	}

	// The last spend stamps the parent's delete-at-height, so it must be the highest one.
	// An unmined spender is replayed at our tip: its height zero wraps, which sorts it last.
	slices.SortStableFunc(sp.replay, func(a, b replay) int { return cmp.Compare(a.height-1, b.height-1) })

	return sp, "", nil
}

// checkPrunedSpender refuses a pruned spender that cannot be replayed: one with an input
// outside this parent, or one on a store that cannot record deleted children.
func (r *Repairer) checkPrunedSpender(parent, spender chainhash.Hash, tx *bt.Tx) (Outcome, error) {
	for vin, in := range tx.Inputs {
		if !in.PreviousTxIDChainHash().IsEqual(&parent) {
			return OutcomePrunedSpender, errors.NewProcessingError("spender %s is mined on our chain but was pruned here, and its input %d spends %s outside this parent", spender.String(), vin, in.PreviousTxIDChainHash().String())
		}
	}

	if _, ok := r.paginated(); !ok {
		return OutcomePrunedSpender, errors.NewProcessingError("spender %s was pruned here and this store cannot record deleted children", spender.String())
	}

	return "", nil
}

// checkLocalSpends refuses a plan that contradicts a local unmined child: an output
// the child spends must be planned as spent by that child. If the peer reports it
// unspent, the rebuild would drop the child's spend and let a double-spend through.
// If the peer reports another spender, the replay would write that spend directly and
// the child would never be marked conflicting.
func (r *Repairer) checkLocalSpends(parent chainhash.Hash, spends []PlannedSpend) error {
	byVout := r.localSpends[parent]
	if len(byVout) == 0 {
		return nil
	}

	planned := make(map[uint32]chainhash.Hash, len(spends))
	for _, s := range spends {
		planned[s.Vout] = s.Spender
	}

	problems := make([]string, 0)

	vouts := make([]uint32, 0, len(byVout))
	for vout := range byVout {
		vouts = append(vouts, vout)
	}

	slices.Sort(vouts)

	for _, vout := range vouts {
		spender, ok := planned[vout]

		for _, child := range byVout[vout] {
			switch {
			case !ok:
				problems = append(problems, fmt.Sprintf("output %d is spent here by unmined %s but unspent at the peer", vout, child.String()))
			case !spender.IsEqual(&child):
				problems = append(problems, fmt.Sprintf("output %d is spent here by unmined %s but by %s at the peer", vout, child.String(), spender.String()))
			}
		}
	}

	if len(problems) > 0 {
		return errors.NewProcessingError("%s", strings.Join(problems, ", "))
	}

	return nil
}

// checkOtherInput reports whether the input's parent is absent here. A present parent
// must already record this outpoint as spent by spender at vin; anything else is an error.
func (r *Repairer) checkOtherInput(ctx context.Context, spender chainhash.Hash, vin int, in *bt.Input) (bool, error) {
	prev := *in.PreviousTxIDChainHash()

	present, err := r.exists(ctx, prev)
	if err != nil {
		return false, err
	}

	if !present {
		return true, nil
	}

	utxoHash, err := util.UTXOHashFromInput(in)
	if err != nil {
		return false, errors.NewProcessingError("spender %s input %d utxo hash", spender.String(), vin, err)
	}

	sr, err := r.store.GetSpend(ctx, &utxo.Spend{TxID: &prev, Vout: in.PreviousTxOutIndex, UTXOHash: utxoHash})
	if err != nil {
		return false, errors.NewStorageError("read %s:%d", prev.String(), in.PreviousTxOutIndex, err)
	}

	// SPENT is required as well: a conflicting or locked output can carry this
	// spender's data, and the replay's own guards would then fail and roll back the
	// spender's other inputs.
	if sr == nil || sr.Status != int(utxo.Status_SPENT) || sr.SpendingData == nil || sr.SpendingData.TxID == nil || !sr.SpendingData.TxID.IsEqual(&spender) || sr.SpendingData.Vin != vin {
		state := "no state"
		if sr != nil {
			state = utxo.Status(sr.Status).String() //nolint:gosec
			if sr.SpendingData != nil {
				state += " by " + sr.SpendingData.String()
			}
		}

		return false, errors.NewProcessingError("spender %s input %d spends %s:%d, which is %s here; the replay would change it", spender.String(), vin, prev.String(), in.PreviousTxOutIndex, state)
	}

	return false, nil
}

// verify reads the parent back and compares it with the plan. With exactBlocks the
// block entries must match the plan exactly; otherwise every planned entry must be
// present. Spent state must match the peer for every output.
func (r *Repairer) verify(ctx context.Context, parent chainhash.Hash, planned Result, outputs int, exactBlocks bool) error {
	got, err := r.store.Get(ctx, &parent, fields.BlockIDs, fields.BlockHeights, fields.Utxos)
	if err != nil {
		return err
	}

	if exactBlocks {
		if !slices.Equal(got.BlockIDs, planned.BlockIDs) {
			return errors.NewProcessingError("block IDs %v, want %v", got.BlockIDs, planned.BlockIDs)
		}

		if !slices.Equal(got.BlockHeights, planned.BlockHeights) {
			return errors.NewProcessingError("block heights %v, want %v", got.BlockHeights, planned.BlockHeights)
		}
	} else if err := containsBlocks(got, planned); err != nil {
		return err
	}

	if len(got.SpendingDatas) != outputs {
		return errors.NewProcessingError("store holds state for %d outputs, transaction has %d", len(got.SpendingDatas), outputs)
	}

	want := make(map[uint32]*spend.SpendingData, len(planned.Spends))
	for _, s := range planned.Spends {
		spender := s.Spender
		want[s.Vout] = spend.NewSpendingData(&spender, s.Vin)
	}

	for vout, sd := range got.SpendingDatas {
		w := want[uint32(vout)] //nolint:gosec

		switch {
		case w == nil && sd == nil:
		case w == nil:
			return errors.NewProcessingError("output %d is spent by %s in the store but unspent at the peer", vout, sd.String())
		case sd == nil || sd.TxID == nil:
			return errors.NewProcessingError("output %d is unspent in the store but spent by %s at the peer", vout, w.String())
		case !sd.TxID.IsEqual(w.TxID) || sd.Vin != w.Vin:
			return errors.NewProcessingError("output %d spent by %s in the store, %s at the peer", vout, sd.String(), w.String())
		}
	}

	return nil
}

func containsBlocks(got *meta.Data, planned Result) error {
	have := make(map[[2]uint32]struct{}, len(got.BlockIDs))

	for i, id := range got.BlockIDs {
		if i < len(got.BlockHeights) {
			have[[2]uint32{id, got.BlockHeights[i]}] = struct{}{}
		}
	}

	for i, id := range planned.BlockIDs {
		if _, ok := have[[2]uint32{id, planned.BlockHeights[i]}]; !ok {
			return errors.NewProcessingError("block %d at height %d is missing; store has IDs %v at heights %v", id, planned.BlockHeights[i], got.BlockIDs, got.BlockHeights)
		}
	}

	return nil
}

// markDeletedChildren records each pruned spender in the deletedChildren bin of the
// record that holds the output it spent, and reads it back. The store then refuses a
// re-broadcast of that spender. The pruner writes no such marker: the store refuses its
// replays by the age of the recorded spend, which a recently mined spender does not have.
func (r *Repairer) markDeletedChildren(parent chainhash.Hash, children []PlannedSpend) error {
	if len(children) == 0 {
		return nil
	}

	ps, ok := r.paginated()
	if !ok {
		return errors.NewProcessingError("store cannot record deleted children")
	}

	for _, c := range children {
		key, err := aerospike.NewKey(ps.GetNamespace(), ps.GetName(), uaerospike.CalculateKeySource(&parent, c.Vout, ps.GetUtxoBatchSize()))
		if err != nil {
			return errors.NewProcessingError("record key for output %d", c.Vout, err)
		}

		child := c.Spender.String()

		resp, aErr := ps.GetClient().Execute(util.GetAerospikeWritePolicy(r.settings, 0), key, teranode_aerospike.LuaPackage, "addDeletedChildren", aerospike.NewValue([]interface{}{child}))
		if aErr != nil {
			return errors.NewStorageError("add deleted child %s for output %d", child, c.Vout, aErr)
		}

		if m, ok := resp.(map[interface{}]interface{}); !ok || m["status"] != "OK" {
			return errors.NewStorageError("add deleted child %s for output %d: response %v", child, c.Vout, resp)
		}

		rec, aErr := ps.GetClient().Get(util.GetAerospikeReadPolicy(r.settings), key, fields.DeletedChildren.String())
		if aErr != nil {
			return errors.NewStorageError("read back deleted children for output %d", c.Vout, aErr)
		}

		dc, _ := rec.Bins[fields.DeletedChildren.String()].(map[interface{}]interface{})
		if dc[child] != true {
			return errors.NewProcessingError("deleted child %s is missing from output %d's record after the write", child, c.Vout)
		}
	}

	return nil
}

// paginatedStore is the part of the Aerospike store the stale-child check needs. The
// utxo.Store interface addresses records by transaction only; pagination records are an
// Aerospike layout detail, so the check is skipped for any other store.
type paginatedStore interface {
	GetUtxoBatchSize() int
	GetClient() *uaerospike.Client
	GetNamespace() string
	GetName() string
}

// unwrapStore returns the store beneath any logging wrappers.
func unwrapStore(s utxo.Store) utxo.Store {
	for {
		u, ok := s.(interface{ Unwrap() utxo.Store })
		if !ok {
			return s
		}

		s = u.Unwrap()
	}
}

// paginated returns the Aerospike view of the store, looking through wrappers such as
// the storelogger that ?logging=true adds.
func (r *Repairer) paginated() (paginatedStore, bool) {
	ps, ok := unwrapStore(r.store).(paginatedStore)
	return ps, ok
}

// requirePaginated fails when settings name an Aerospike store but the store the tool
// holds cannot be reached as one: the stale-record check and the deleted-child writes
// would then be skipped silently.
func requirePaginated(tSettings *settings.Settings, store utxo.Store) error {
	u := tSettings.UtxoStore.UtxoStore
	if u == nil || u.Scheme != "aerospike" {
		return nil
	}

	if _, ok := unwrapStore(store).(paginatedStore); !ok {
		return errors.NewStorageError("the utxo store is configured as aerospike but is %T, which the repair cannot see through; stale pagination records could be missed", store)
	}

	return nil
}

// findStaleChildRecords returns the keys of pagination records that survived the
// master's deletion. The pruner stamps master and children with the same deleteAtHeight,
// but a failed cascade or a master-only Delete leaves children behind (see
// Store.DeleteComplete). A surviving child keeps its old spent state and locked flag, so
// a rebuild on top of it never re-signals ALLSPENT to the new master and a descendant
// addressing it can get TX_LOCKED. They are removed and rebuilt from the peer instead.
func (r *Repairer) findStaleChildRecords(parent chainhash.Hash, outputs int) ([]*aerospike.Key, error) {
	ps, ok := r.paginated()
	if !ok || ps.GetUtxoBatchSize() <= 0 {
		return nil, nil
	}

	batchSize := ps.GetUtxoBatchSize()
	extra := (outputs+batchSize-1)/batchSize - 1

	stale := make([]*aerospike.Key, 0)

	for n := 1; n <= extra; n++ {
		key, err := aerospike.NewKey(ps.GetNamespace(), ps.GetName(), uaerospike.CalculateKeySourceInternal(&parent, uint32(n))) //nolint:gosec
		if err != nil {
			return nil, errors.NewProcessingError("child record key %d for %s", n, parent.String(), err)
		}

		exists, err := ps.GetClient().Exists(util.GetAerospikeReadPolicy(r.settings), key)
		if err != nil {
			return nil, errors.NewStorageError("check child record %d for %s", n, parent.String(), err)
		}

		if exists {
			r.logger.Warnf("[repair-missing-parents] %s: pagination record %d survived the master's deletion; it will be removed and rebuilt", parent.String(), n)
			stale = append(stale, key)
		}
	}

	return stale, nil
}

func (r *Repairer) deleteStaleChildRecords(keys []*aerospike.Key) error {
	if len(keys) == 0 {
		return nil
	}

	ps, ok := r.paginated()
	if !ok {
		return errors.NewProcessingError("store cannot delete pagination records")
	}

	for _, key := range keys {
		if _, err := ps.GetClient().Delete(util.GetAerospikeWritePolicy(r.settings, 0), key); err != nil && !errors.Is(err, aerospike.ErrKeyNotFound) {
			return errors.NewStorageError("delete stale child record %v", key, err)
		}
	}

	return nil
}
