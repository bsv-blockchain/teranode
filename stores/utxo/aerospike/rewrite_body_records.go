package aerospike

import (
	"bytes"
	"context"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util"
)

// BodyRewriteOutcome says what the body rewrite did with one record.
type BodyRewriteOutcome string

const (
	BodyRewriteRewritten       BodyRewriteOutcome = "rewritten"
	BodyRewriteWouldRewrite    BodyRewriteOutcome = "would-rewrite"
	BodyRewriteAlreadyBodyless BodyRewriteOutcome = "already-bodyless"
	BodyRewriteExternal        BodyRewriteOutcome = "external"
	BodyRewriteCreating        BodyRewriteOutcome = "creating"
	BodyRewriteConflicting     BodyRewriteOutcome = "conflicting"
	BodyRewriteLocked          BodyRewriteOutcome = "locked"
	BodyRewriteReassigned      BodyRewriteOutcome = "reassigned"
	BodyRewritePendingDelete   BodyRewriteOutcome = "pending-delete"
	BodyRewriteNotMined        BodyRewriteOutcome = "not-mined"
	BodyRewriteAboveCheckpoint BodyRewriteOutcome = "above-checkpoint"
	BodyRewriteOffChain        BodyRewriteOutcome = "off-chain"
	BodyRewritePaged           BodyRewriteOutcome = "paged"
	BodyRewriteChanged         BodyRewriteOutcome = "changed-during-run"
)

// BodyRewriteLimits are the heights the rewrite may act below. ProvenHeight is the highest
// hardcoded checkpoint the stored best chain holds with its pinned hash: a record mined on any
// block above it keeps its body. OnChain holds the IDs of the best chain's blocks from genesis to
// that checkpoint: a height alone does not prove a record is on the checkpointed chain, so a record
// none of whose block IDs is in OnChain keeps its body.
type BodyRewriteLimits struct {
	ProvenHeight uint32
	OnChain      map[uint32]struct{}
}

// BodyRewriteSaving is the payload one record gives up, and keeps, in bytes. The sizes are of the
// bin values, not of the record on the device, which adds Aerospike's own headers and bin names.
type BodyRewriteSaving struct {
	Inputs      int64 // the inputs bin
	Unspendable int64 // outputs the record never gave a utxo hash
	Kept        int64 // every bin value the rewritten record still holds, the size of its new copy
}

// Add adds other to s.
func (s *BodyRewriteSaving) Add(other BodyRewriteSaving) {
	s.Inputs += other.Inputs
	s.Unspendable += other.Unspendable
	s.Kept += other.Kept
}

// Saved is the payload the rewrite removes.
func (s *BodyRewriteSaving) Saved() int64 {
	return s.Inputs + s.Unspendable
}

// planBodyRewrite decides what a record written with its body becomes: the body-less record
// skipsTxBodyAtCreate writes, which keeps every output that has a utxo hash, spent or not, since a
// spend can be undone and the output must then be readable again. bins are all of the record's bins. It returns the new outputs bin, or an outcome saying why the record stays as
// it is. An error means the record does not hold what a create writes, and it is left alone.
func planBodyRewrite(bins aerospike.BinMap, limits BodyRewriteLimits) ([]interface{}, BodyRewriteSaving, BodyRewriteOutcome, error) {
	var saving BodyRewriteSaving

	if bodyNotRetained(bins) {
		return nil, saving, BodyRewriteAlreadyBodyless, nil
	}

	skip, outcome, err := bodyRewriteSkip(bins, limits)
	if err != nil {
		return nil, BodyRewriteSaving{}, "", err
	}

	if skip {
		return nil, saving, outcome, nil
	}

	txHash, err := chainhash.NewHash(asBytes(bins[fields.TxID.String()]))
	if err != nil {
		return nil, saving, "", errors.NewStorageError("the record has no txID", err)
	}

	outputs, okOutputs := bins[fields.Outputs.String()].([]interface{})
	utxos, okUtxos := bins[fields.Utxos.String()].([]interface{})

	if !okOutputs || !okUtxos || len(outputs) != len(utxos) {
		return nil, saving, "", errors.NewStorageError("[%s] the record's outputs and utxos bins do not agree slot for slot", txHash)
	}

	kept := make([]interface{}, len(outputs))

	for i, value := range outputs {
		output := asBytes(value)

		if utxos[i] == nil {
			saving.Unspendable += int64(len(output))
			continue
		}

		slot, ok := utxos[i].([]byte)
		if !ok || len(slot) < chainhash.HashSize || output == nil {
			return nil, saving, "", errors.NewStorageError("[%s] utxos slot %d holds no hash for its output", txHash, i)
		}

		if err := checkOutputHash(txHash, uint32(i), output, slot[:chainhash.HashSize]); err != nil { //nolint:gosec // i < len(outputs)
			return nil, saving, "", err
		}

		kept[i] = output
	}

	saving.Inputs = payloadSize(bins[fields.Inputs.String()])

	for name, value := range bins {
		switch name {
		case fields.Inputs.String(), fields.Outputs.String():
			continue
		}

		saving.Kept += int64(len(name)) + payloadSize(value)
	}

	saving.Kept += int64(len(fields.Outputs.String())+len(binBodySkipped)+1) + payloadSize(kept)

	return kept, saving, "", nil
}

// bodyRewriteSkip reports why a record keeps its body: the conditions skipsTxBodyAtCreate puts on
// a create, read from the record, and a record the pruner is about to delete.
func bodyRewriteSkip(bins aerospike.BinMap, limits BodyRewriteLimits) (bool, BodyRewriteOutcome, error) {
	flags := []struct {
		field   fields.FieldName
		outcome BodyRewriteOutcome
	}{
		{fields.External, BodyRewriteExternal},
		{fields.Creating, BodyRewriteCreating},
		{fields.Conflicting, BodyRewriteConflicting},
		{fields.Locked, BodyRewriteLocked},
	}

	for _, flag := range flags {
		if set, _ := bins[flag.field.String()].(bool); set {
			return true, flag.outcome, nil
		}
	}

	if bins[fields.Reassignments.String()] != nil {
		return true, BodyRewriteReassigned, nil
	}

	if bins[fields.DeleteAtHeight.String()] != nil {
		return true, BodyRewritePendingDelete, nil
	}

	if pages, _ := bins[fields.TotalExtraRecs.String()].(int); pages != 0 {
		return true, BodyRewritePaged, nil
	}

	if bins[fields.UnminedSince.String()] != nil || bins[fields.BlockHeights.String()] == nil {
		return true, BodyRewriteNotMined, nil
	}

	heights, err := processBlockHeights(bins)
	if err != nil {
		return false, "", err
	}

	if len(heights) == 0 {
		return true, BodyRewriteNotMined, nil
	}

	for _, height := range heights {
		if height > limits.ProvenHeight {
			return true, BodyRewriteAboveCheckpoint, nil
		}
	}

	if value, present := bins[fields.BlockIDs.String()]; present && value != nil {
		if _, isList := value.([]interface{}); !isList {
			return false, "", errors.NewProcessingError("the blockIDs bin is a %T, not a list", value)
		}
	}

	blockIDs, err := processBlockIDs(bins)
	if err != nil {
		return false, "", err
	}

	// The two lists are written together, one entry per block, so lists of different lengths are
	// malformed. A record with no block IDs is judged off the best chain below.
	if len(blockIDs) > 0 && len(blockIDs) != len(heights) {
		return false, "", errors.NewProcessingError("the record has %d block heights and %d block IDs", len(heights), len(blockIDs))
	}

	for _, blockID := range blockIDs {
		if _, ok := limits.OnChain[blockID]; ok {
			return false, "", nil
		}
	}

	return true, BodyRewriteOffChain, nil
}

// checkOutputHash fails unless output, as the outputs bin holds it, hashes to the record's utxo
// hash for it.
func checkOutputHash(txHash *chainhash.Hash, index uint32, output, want []byte) error {
	parsed := &bt.Output{}
	if _, err := parsed.ReadFrom(bytes.NewReader(output)); err != nil {
		return errors.NewStorageError("[%s] output %d does not parse", txHash, index, err)
	}

	hash, err := util.UTXOHash(txHash, index, parsed.LockingScript, parsed.Satoshis)
	if err != nil {
		return errors.NewProcessingError("[%s] could not hash output %d", txHash, index, err)
	}

	if !bytes.Equal(hash[:], want) {
		return errors.NewStorageError("[%s] output %d does not match the record's utxo hash", txHash, index)
	}

	return nil
}

// sameOutputsBin reports whether value, an outputs bin read from a record, holds exactly want.
func sameOutputsBin(value interface{}, want []interface{}) bool {
	got, ok := value.([]interface{})
	if !ok || len(got) != len(want) {
		return false
	}

	for i := range got {
		if (got[i] == nil) != (want[i] == nil) || !bytes.Equal(asBytes(got[i]), asBytes(want[i])) {
			return false
		}
	}

	return true
}

func asBytes(value interface{}) []byte {
	b, _ := value.([]byte)

	return b
}

// payloadSize is the size in bytes of a bin value: the bytes of a blob or string, eight for a
// number, one for a boolean, and the sum of the elements of a list or map.
func payloadSize(value interface{}) int64 {
	switch v := value.(type) {
	case nil:
		return 0
	case []byte:
		return int64(len(v))
	case string:
		return int64(len(v))
	case bool:
		return 1
	case []interface{}:
		var size int64
		for _, element := range v {
			size += 1 + payloadSize(element)
		}

		return size
	case map[interface{}]interface{}:
		var size int64
		for key, element := range v {
			size += payloadSize(key) + payloadSize(element)
		}

		return size
	default:
		return 8
	}
}

// rewriteBodyRecord writes plan's outputs into rec as the body-less record and removes its inputs
// bin, in one write that fails if the record changed since rec was read. A generation error can
// come from the client's own retry of a write that landed, so the record is read again before the
// write counts as lost to a change.
func (s *Store) rewriteBodyRecord(rec *aerospike.Record, kept []interface{}) (BodyRewriteOutcome, error) {
	policy := util.GetAerospikeWritePolicy(s.settings, 0)
	policy.RecordExistsAction = aerospike.UPDATE_ONLY
	policy.GenerationPolicy = aerospike.EXPECT_GEN_EQUAL
	policy.Generation = rec.Generation
	policy.Expiration = aerospike.TTLDontUpdate

	bins := aerospike.BinMap{
		fields.Outputs.String(): kept,
		binBodySkipped:          true,
		fields.Inputs.String():  nil,
	}

	aErr := s.client.Put(policy, rec.Key, bins)
	if aErr == nil {
		return BodyRewriteRewritten, nil
	}

	if !aErr.Matches(types.GENERATION_ERROR, types.KEY_NOT_FOUND_ERROR) {
		return "", errors.NewStorageError("could not rewrite the record", aErr)
	}

	now, getErr := s.client.Get(util.GetAerospikeReadPolicy(s.settings), rec.Key, fields.Inputs.String(), binBodySkipped, fields.Outputs.String())
	if getErr != nil {
		if getErr.Matches(types.KEY_NOT_FOUND_ERROR) {
			return BodyRewriteChanged, nil
		}

		return "", errors.NewStorageError("could not read the record back after a generation error", getErr)
	}

	if bodyNotRetained(now.Bins) && sameOutputsBin(now.Bins[fields.Outputs.String()], kept) {
		return BodyRewriteRewritten, nil
	}

	return BodyRewriteChanged, nil
}

// BodyRewriteOptions configure RewriteBodyRecords.
type BodyRewriteOptions struct {
	Limits     BodyRewriteLimits
	Partitions []int // the partitions to scan, each once
	Workers    int   // partitions scanned at once
	DryRun     bool

	// The free-space guard, for a run that writes. A write waits while the namespace's
	// data_avail_pct is below MinAvailPct, and the run stops once it has waited PauseTimeout. A
	// run does not start below StartAvailPct. The share is read again every CheckEvery (default one
	// second) and after every CheckBytes of new copies (default 64 MiB, counting each record as
	// writeBytes of its bin values, an upper estimate of its size in Aerospike), so writes no reading has seen are at most CheckBytes plus
	// one record per worker; a run refuses a MinAvailPct whose bytes are less than twice that. AvailPct reads the free share; nil
	// reads the namespace statistics.
	MinAvailPct   int
	StartAvailPct int
	PauseTimeout  time.Duration
	CheckEvery    time.Duration
	CheckBytes    int64
	// TotalBytes reads the namespace's size; nil reads its statistics.
	TotalBytes func() (int64, error)
	AvailPct   func() (int, error)

	// Progress is called after each partition with its number and the run's totals so far.
	Progress func(partition int, totals BodyRewriteTotals)
}

// BodyRewriteTotals counts a RewriteBodyRecords run.
type BodyRewriteTotals struct {
	Scanned  int64
	Outcomes map[BodyRewriteOutcome]int64
	Errors   int64
	Saving   BodyRewriteSaving // of the records rewritten, or that would be on a dry run
}

func (t *BodyRewriteTotals) copy() BodyRewriteTotals {
	out := *t
	out.Outcomes = make(map[BodyRewriteOutcome]int64, len(t.Outcomes))

	for outcome, n := range t.Outcomes {
		out.Outcomes[outcome] = n
	}

	return out
}

// RewriteBodyRecords rewrites every record in opts.Partitions that a create below the checkpoint
// would have written without its body (see planBodyRewrite) into that body-less shape. Only
// records that still have an inputs bin and no body-skipped marker are read. Each record is one
// write, so a run stopped at any point leaves every record either as it was or rewritten, and a
// second run skips the rewritten ones. Stop teranode first.
func (s *Store) RewriteBodyRecords(ctx context.Context, opts BodyRewriteOptions) (BodyRewriteTotals, error) {
	totals := BodyRewriteTotals{Outcomes: map[BodyRewriteOutcome]int64{}}

	if opts.Workers > maxRewriteWorkers {
		return totals, errors.NewConfigurationError("%d workers is more than the %d a run allows", opts.Workers, maxRewriteWorkers)
	}

	var guard *spaceGuard

	if !opts.DryRun {
		if opts.MinAvailPct < 1 {
			return totals, errors.NewConfigurationError("a run needs a free-space floor of at least 1%%, not %d", opts.MinAvailPct)
		}

		avail := opts.AvailPct
		if avail == nil {
			avail = s.DataAvailPct
		}

		guard = &spaceGuard{avail: avail, min: opts.MinAvailPct, timeout: opts.PauseTimeout, every: opts.CheckEvery, budget: opts.CheckBytes}
		if guard.every <= 0 {
			guard.every = time.Second
		}

		if guard.budget <= 0 {
			guard.budget = 64 << 20
		}

		// The writes no reading has seen are at most the budget plus one record per worker. The
		// floor must hold twice that, so they cannot reach the last free blocks.
		totalBytes := opts.TotalBytes
		if totalBytes == nil {
			totalBytes = s.DataTotalBytes
		}

		total, err := totalBytes()
		if err != nil {
			return totals, err
		}

		unseen := guard.budget + int64(max(opts.Workers, 1))*maxRecordBytes
		if floor := total / 100 * int64(opts.MinAvailPct); floor < 2*unseen {
			return totals, errors.NewConfigurationError("a floor of %d%% is %d bytes, less than twice the %d bytes the run can write unseen; raise --min-avail-pct or lower --workers", opts.MinAvailPct, floor, unseen)
		}

		if guard.timeout <= 0 {
			guard.timeout = 10 * time.Minute
		}

		pct, err := avail()
		if err != nil {
			return totals, err
		}

		if pct < opts.StartAvailPct {
			return totals, errors.NewProcessingError("data_avail_pct is %d, below the %d a run needs to start", pct, opts.StartAvailPct)
		}

		guard.last = pct
		guard.checked = time.Now()
	}

	var (
		mu       sync.Mutex
		firstErr error
		wg       sync.WaitGroup
	)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan int)

	for i := 0; i < max(opts.Workers, 1); i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for partition := range jobs {
				part, err := s.rewritePartition(ctx, partition, opts, guard)

				mu.Lock()
				totals.Scanned += part.Scanned
				totals.Errors += part.Errors
				totals.Saving.Add(part.Saving)

				for outcome, n := range part.Outcomes {
					totals.Outcomes[outcome] += n
				}

				if err != nil && firstErr == nil {
					firstErr = err
					cancel()
				}

				snapshot := totals.copy()
				mu.Unlock()

				if err == nil && opts.Progress != nil {
					opts.Progress(partition, snapshot)
				}
			}
		}()
	}

feed:
	for _, partition := range opts.Partitions {
		select {
		case jobs <- partition:
		case <-ctx.Done():
			break feed
		}
	}

	close(jobs)
	wg.Wait()

	if firstErr != nil {
		return totals, firstErr
	}

	return totals, ctx.Err()
}

// rewritePartition rewrites the records of one partition. A record that fails a check is counted
// as an error and left alone; a failed scan or write stops the run.
func (s *Store) rewritePartition(ctx context.Context, partition int, opts BodyRewriteOptions, guard *spaceGuard) (BodyRewriteTotals, error) {
	totals := BodyRewriteTotals{Outcomes: map[BodyRewriteOutcome]int64{}}

	policy := aerospike.NewQueryPolicy()
	policy.FilterExpression = aerospike.ExpAnd(
		aerospike.ExpBinExists(fields.Inputs.String()),
		aerospike.ExpNot(aerospike.ExpBinExists(binBodySkipped)),
	)

	stmt := aerospike.NewStatement(s.namespace, s.setName)

	recordset, aErr := s.client.QueryPartitions(policy, stmt, aerospike.NewPartitionFilterByRange(partition, 1))
	if aErr != nil {
		return totals, errors.NewStorageError("could not scan partition %d", partition, aErr)
	}

	// On a cancel the worker stops waiting for the next record, but closing the recordset waits for
	// the client's network read in progress to return: an idle socket gives up after the socket
	// timeout (30 s by default), and a server sending a reply slowly can hold it longer.
	defer func() { _ = recordset.Close() }()

	results := recordset.Results()

	for {
		var result *aerospike.Result

		select {
		case <-ctx.Done():
			return totals, ctx.Err()
		case next, ok := <-results:
			if !ok {
				return totals, ctx.Err()
			}

			result = next
		}

		if err := ctx.Err(); err != nil {
			return totals, err
		}

		if result.Err != nil {
			return totals, errors.NewStorageError("scan of partition %d failed", partition, result.Err)
		}

		totals.Scanned++

		kept, saving, outcome, err := planBodyRewrite(result.Record.Bins, opts.Limits)
		if err != nil {
			totals.Errors++
			s.logger.Warnf("[RewriteBodyRecords] partition %d: %v", partition, err)

			continue
		}

		if outcome == "" {
			if opts.DryRun {
				outcome = BodyRewriteWouldRewrite
			} else {
				if err := guard.wait(ctx, writeBytes(saving.Kept)); err != nil {
					return totals, err
				}

				if outcome, err = s.rewriteBodyRecord(result.Record, kept); err != nil {
					return totals, errors.NewStorageError("partition %d", partition, err)
				}
			}

			if outcome != BodyRewriteChanged {
				totals.Saving.Add(saving)
			}
		}

		totals.Outcomes[outcome]++
	}
}

// maxRecordBytes bounds one record's write: Aerospike refuses a record larger than its write block,
// at most 8 MiB.
const maxRecordBytes = 8 << 20

// maxRewriteWorkers bounds --workers, so the bytes a run can write unseen (one record per worker)
// cannot overflow.
const maxRewriteWorkers = 1024

// recordOverheadBytes covers a record's header, its bin headers and rounding, for the dozen bins a
// transaction record holds.
const recordOverheadBytes = 256

// writeBytes bounds the bytes Aerospike writes for a record whose bin values come to kept. In the
// outputs and utxos lists, which grow with the transaction, each element carries at most 6 bytes of
// header and each that is not nil holds at least 9 (an output's satoshis and script length; a utxo
// slot's 32-byte hash), so doubling kept covers their element headers. recordOverheadBytes covers
// the rest: record and bin headers, rounding, and the few integers of the block-heights lists.
func writeBytes(kept int64) int64 {
	return 2*kept + recordOverheadBytes
}

// spaceGuard holds writes back while the namespace's free write blocks are low. With
// stop-writes-avail-pct at 0, nothing else stops a run before the files fill.
type spaceGuard struct {
	avail   func() (int, error)
	min     int
	timeout time.Duration
	every   time.Duration
	budget  int64 // bytes the writes may take between two readings

	mu      sync.Mutex
	last    int
	checked time.Time
	written int64 // bytes let through since the last reading
}

// wait returns once data_avail_pct is at least min, for a write of size bytes. It reads the share
// again when the last reading is older than every, or when this write would take the bytes let
// through since it past budget. So the writes no reading has seen are at most budget, plus the
// writes still in flight when it was taken, one per worker. It fails when the reading fails, or when
// the share stays below min for timeout: defrag is not freeing blocks as fast as the run writes.
func (g *spaceGuard) wait(ctx context.Context, size int64) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	var lowSince time.Time

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		if time.Since(g.checked) >= g.every || g.last < g.min || g.written+size > g.budget {
			pct, err := g.avail()
			if err != nil {
				return errors.NewStorageError("could not read the free share of the namespace; stopping", err)
			}

			g.last = pct
			g.checked = time.Now()
			g.written = 0
		}

		if g.last >= g.min {
			if err := ctx.Err(); err != nil {
				return err
			}

			g.written += size

			return nil
		}

		if lowSince.IsZero() {
			lowSince = time.Now()
		}

		if time.Since(lowSince) >= g.timeout {
			return errors.NewProcessingError("data_avail_pct stayed at %d, below %d, for %s; stopping", g.last, g.min, g.timeout)
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(max(g.every, 10*time.Millisecond)):
		}
	}
}

// DataAvailPct returns the namespace's data_avail_pct, the share of its write blocks that are
// free, the lowest over the cluster's nodes. It fails when a node does not report it.
func (s *Store) DataAvailPct() (int, error) {
	nodes := s.client.GetNodes()
	if len(nodes) == 0 {
		return 0, errors.NewStorageError("no aerospike node to ask for data_avail_pct")
	}

	lowest := 101
	command := "namespace/" + s.namespace

	for _, node := range nodes {
		info, err := node.RequestInfo(aerospike.NewInfoPolicy(), command)
		if err != nil {
			return 0, errors.NewStorageError("could not read %s from node %s", command, node.GetName(), err)
		}

		pct, ok := infoStat(info[command], "data_avail_pct")
		if !ok {
			return 0, errors.NewStorageError("node %s reports no data_avail_pct for %s", node.GetName(), s.namespace)
		}

		lowest = min(lowest, pct)
	}

	return lowest, nil
}

// DataTotalBytes returns the namespace's data_total_bytes, the smallest over the cluster's nodes.
func (s *Store) DataTotalBytes() (int64, error) {
	nodes := s.client.GetNodes()
	if len(nodes) == 0 {
		return 0, errors.NewStorageError("no aerospike node to ask for data_total_bytes")
	}

	var smallest int64 = -1

	command := "namespace/" + s.namespace

	for _, node := range nodes {
		info, err := node.RequestInfo(aerospike.NewInfoPolicy(), command)
		if err != nil {
			return 0, errors.NewStorageError("could not read %s from node %s", command, node.GetName(), err)
		}

		total, ok := infoStat(info[command], "data_total_bytes")
		if !ok {
			return 0, errors.NewStorageError("node %s reports no data_total_bytes for %s", node.GetName(), s.namespace)
		}

		if smallest < 0 || int64(total) < smallest {
			smallest = int64(total)
		}
	}

	return smallest, nil
}

// infoStat reads one integer statistic from an info response of name=value pairs separated by
// semicolons.
func infoStat(response, name string) (int, bool) {
	for _, pair := range strings.Split(response, ";") {
		key, value, found := strings.Cut(pair, "=")
		if !found || key != name {
			continue
		}

		n, err := strconv.Atoi(value)

		return n, err == nil
	}

	return 0, false
}
