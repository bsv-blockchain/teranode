package netsync

import (
	"encoding/binary"
	"io"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	txmap "github.com/bsv-blockchain/go-tx-map"
	"github.com/bsv-blockchain/teranode/errors"
)

// subtreeEmitFunc is called once per completed subtree, in block order. The
// builder drops its reference to all three artefacts as soon as this returns, so
// an implementation that needs them beyond the call must take its own copy.
type subtreeEmitFunc func(index int, st *subtreepkg.Subtree, data *subtreepkg.Data, meta *subtreepkg.Meta) error

// subtreeDataSink receives one subtree's data file a transaction at a time, so the builder can let
// each transaction go once it is written instead of holding the whole subtree's until it is full.
// Abort discards what was written; it is safe to call more than once.
type subtreeDataSink interface {
	// Write takes raw bytes of the data file: BeginTx writes a transaction's start through it and
	// the block stream copies the rest.
	io.Writer
	WriteTx(tx *bt.Tx) error
	Abort()
}

// builderOption configures a blockStreamBuilder.
type builderOption func(*blockStreamBuilder)

// withSubtreeDataSink has the builder stream each subtree's data through a sink from open, called
// once per subtree with its index. When open returns a nil sink, that subtree's transactions are
// held in a subtreepkg.Data as before, and the emit function gets it; with a sink, emit gets nil
// data and whoever opened the sink commits it.
func withSubtreeDataSink(open func(index int) (subtreeDataSink, error)) builderOption {
	return func(b *blockStreamBuilder) {
		b.openData = open
	}
}

// blockStreamBuilder turns a stream of a block's transactions into subtrees,
// emitting each one as it fills and keeping only its root hash afterwards.
//
// It can decide the whole partition before the first transaction arrives because
// a block message carries its transaction count immediately after the 80-byte
// header. That is what makes streaming possible at all: the subtree sizes are
// known up front rather than discovered at the end.
//
// Resident state is one subtree under construction plus one 32-byte hash per
// completed subtree. On mainnet, where a subtree holds 4096 transactions, a
// 260,000-transaction block is 64 hashes and one subtree rather than the whole
// block.
type blockStreamBuilder struct {
	maxItems     int
	txCount      int
	subtreeCount int
	subtreeSize  int
	finalLeaves  int

	emit func(int, *subtreepkg.Subtree, *subtreepkg.Data, *subtreepkg.Meta) error
	acc  *merkleAccumulator

	current     *subtreepkg.Subtree
	currentData *subtreepkg.Data
	// currentSink streams the current subtree's data when openData supplied one.
	currentSink subtreeDataSink
	openData    func(index int) (subtreeDataSink, error)
	// begun is set by BeginTx and read by the AddStreamedTx that follows: the transaction's start
	// is already in the data file, and begunExtended says in which form.
	begun         bool
	begunExtended bool
	prefix        []byte
	currentMeta   *subtreepkg.Meta
	currentCap    int

	subtreeHashes []chainhash.Hash
	emitted       int
	seen          int
	failed        error

	// dedup rejects a transaction whose hash has already appeared in this block.
	//
	// The merkle root cannot catch that: the duplicate-last-when-odd rule means a
	// mutated transaction list produces the same root, the same header and the
	// same block hash as the honest one, so CheckMerkleRoot passes on it. This is
	// the only thing that catches it, and it is required below the checkpoint too,
	// because a checkpoint anchors the block HASH while the peer supplies the BODY
	// (model/check_duplicate_txs.go:23).
	//
	// Put IS the check: it fails when the hash repeats, so there is no second
	// scan and nothing is re-read. The constructor refuses a nil map rather than
	// accept one: commit 143350330 left one route without this check and
	// c753d2e46 had to add it back (model/check_duplicate_txs.go), so a
	// constructor that lets an integrator silently skip it reintroduces the same
	// fault by a different door.
	dedup dedupPutter

	// recentOutputs maps a transaction seen earlier in THIS block to its
	// outputs, so a child spending one can be extended without a store lookup.
	//
	// Bounded, and the bound is the whole design. Remembering every output of
	// every transaction would put the block's entire output data back in the
	// heap, which is exactly what streaming the block exists to avoid: a decoded
	// block was measured at 3.3 to 12.1 GB against a 6 GiB process ceiling.
	// In-block spends cluster near their parent, so a small window catches the
	// great majority at fixed cost, and anything it misses is simply stored
	// unextended and re-extended by the reader, which it already does for every
	// out-of-block parent.
	recentOutputs map[chainhash.Hash][]*bt.Output
	// recentOrder is the insertion order of recentOutputs, so the oldest entry
	// is the one evicted.
	recentOrder []chainhash.Hash
	// recentLimit is how many transactions' outputs are remembered at once.
	recentLimit int
	// recentOutputLimit is how many outputs are remembered at once, across those
	// transactions, and recentOutputCount how many are held now.
	recentOutputLimit int
	recentOutputCount int
}

// streamExtendWindow is how many recent transactions' outputs the builder keeps
// so a child spending a parent in the same block can be extended without a store
// lookup. Best effort by design: a miss costs nothing beyond the reader
// re-extending, which it does for out-of-block parents anyway.
const streamExtendWindow = 4096

// streamExtendOutputWindow bounds the same window in outputs. The transaction
// bound alone let 4,096 fan-out transactions of up to 200,000 outputs each stay
// live: 4.1 to 4.5 GB across the streams on mainnet-aero on 2026-12-06, which
// held the heap at the process limit. One such transaction still fits.
const streamExtendOutputWindow = 1 << 18

// dedupPutter is the one call the builder makes on its duplicate-transaction map. Any txmap.TxMap
// satisfies it, and so does the pipeline sink's pipelineDedupMap, which is deliberately not a
// txmap.TxMap (see its doc comment).
type dedupPutter interface {
	Put(hash chainhash.Hash, value uint64) error
}

// newBlockStreamBuilder prepares a builder for a block declaring txCount
// transactions, including its coinbase, partitioned into subtrees of at most
// maxItems leaves. dedup rejects a block carrying the same transaction twice; it
// may be an in-memory map, the disk-backed one or the pipeline sink's map that
// moves from one to the other, and the builder does not care which is in use. dedup must not be
// nil: a nil map would silently disable the CVE-2012-2459 duplicate-transaction
// check, so the constructor refuses it outright instead of letting a hurried
// caller reach for nil.
func newBlockStreamBuilder(txCount, maxItems int, coinbase *bt.Tx, emit subtreeEmitFunc, dedup dedupPutter, opts ...builderOption) (*blockStreamBuilder, error) {
	if coinbase == nil {
		return nil, errors.NewProcessingError("[blockStreamBuilder] no coinbase transaction")
	}

	if emit == nil {
		return nil, errors.NewProcessingError("[blockStreamBuilder] no emit function")
	}

	if dedup == nil {
		return nil, errors.NewProcessingError("[blockStreamBuilder] no duplicate-transaction map (dedup)")
	}

	// A coinbase-only block (txCount <= 1) has no transactions to stream: the
	// caller's early return for this case (handle_block.go prepareSubtrees)
	// produces zero subtrees and zero files, but this builder would instead emit
	// one subtree whose root is the go-subtree CoinbasePlaceholder constant —
	// the same placeholder root for every coinbase-only block in the chain, so
	// every one of them would write three files under the same three keys,
	// overwriting each other, and hand back a subtree list production never
	// produces. Refuse it outright rather than diverge from that caller.
	if txCount <= 1 {
		return nil, errors.NewProcessingError("[blockStreamBuilder] refusing a coinbase-only block, got tx count %d", txCount)
	}

	size, count, finalLeaves, err := partitionLegacyBlock(txCount, maxItems)
	if err != nil {
		return nil, err
	}

	acc, err := newMerkleAccumulator(count, coinbase.TxIDChainHash(), uint64(coinbase.Size()))
	if err != nil {
		return nil, err
	}

	b := &blockStreamBuilder{
		maxItems:      maxItems,
		txCount:       txCount,
		subtreeCount:  count,
		subtreeSize:   size,
		finalLeaves:   finalLeaves,
		emit:          emit,
		acc:           acc,
		subtreeHashes: make([]chainhash.Hash, 0, count),
		dedup:         dedup,
		recentLimit:   streamExtendWindow,

		recentOutputLimit: streamExtendOutputWindow,
	}

	for _, opt := range opts {
		opt(b)
	}

	if err = b.startSubtree(); err != nil {
		return nil, err
	}

	// The coinbase occupies slot zero as a placeholder. Its real transaction id
	// is substituted when the first subtree's root is taken, which is what
	// merkleAccumulator does on the first Add.
	if err = b.current.AddCoinbaseNode(); err != nil {
		return nil, errors.NewSubtreeError("[blockStreamBuilder] failed adding the coinbase placeholder", err)
	}

	b.seen = 1

	return b, nil
}

// startSubtree opens the next subtree, sized from the partition decided in the
// constructor. Only the final subtree may be smaller than the rest.
func (b *blockStreamBuilder) startSubtree() error {
	capacity := b.subtreeSize
	if b.emitted == b.subtreeCount-1 && b.subtreeCount > 1 && b.finalLeaves < b.subtreeSize {
		capacity = b.finalLeaves
	}

	st, err := subtreepkg.NewIncompleteTreeByLeafCount(capacity)
	if err != nil {
		return errors.NewSubtreeError("[blockStreamBuilder] failed creating subtree %d of %d", b.emitted, b.subtreeCount, err)
	}

	b.current = st
	b.currentData = nil
	b.currentSink = nil
	b.currentMeta = subtreepkg.NewSubtreeMeta(st)
	b.currentCap = capacity

	if b.openData != nil {
		sink, err := b.openData(b.emitted)
		if err != nil {
			return errors.NewStorageError("[blockStreamBuilder] failed opening the data file for subtree %d", b.emitted, err)
		}

		b.currentSink = sink
	}

	if b.currentSink == nil {
		b.currentData = subtreepkg.NewSubtreeData(st)
	}

	return nil
}

// AddTx adds one transaction in block order, emitting the current subtree if it
// becomes full. txHash is passed in rather than recomputed because the caller has
// already hashed the transaction to know what it is.
func (b *blockStreamBuilder) AddTx(tx *bt.Tx, txHash *chainhash.Hash) error {
	if tx == nil {
		return b.addTx(tx, txHash, 0)
	}

	return b.addTx(tx, txHash, uint64(tx.Size()))
}

// BeginTx is called by the block stream once a transaction's version and inputs are read and
// before any output. It extends the inputs from this block, writes the transaction's start to the
// current subtree's data file in the form that gives, and returns the file so the stream copies the
// outputs straight into it. The transaction is then finished with AddStreamedTx.
//
// This is what lets the file be written from the bytes as they arrive: the outputs, which at these
// heights are nearly all of a block's bytes, go from the socket to the file once, and are never
// serialized again. The inputs are written from the parsed transaction because extended form puts
// each spent output's value and script after its input, and whether every input can be extended is
// known only once all of them are read.
//
// It returns no writer when there is no data file to stream into, and the transaction is then
// held and written as AddTx does.
func (b *blockStreamBuilder) BeginTx(tx *bt.Tx) (io.Writer, error) {
	if b.failed != nil {
		return nil, b.failed
	}

	if b.currentSink == nil || tx == nil {
		return nil, nil
	}

	extended := b.extendFromBlock(tx)

	prefix := binary.LittleEndian.AppendUint32(b.prefix[:0], tx.Version)
	if extended {
		prefix = append(prefix, extendedMarker...)
	}

	prefix = append(prefix, bt.VarInt(uint64(len(tx.Inputs))).Bytes()...)

	// Appended straight into the buffer the builder keeps. Called without it, go-bt builds a
	// fresh slice per input for this to copy: 3.9 GB in ten minutes on mainnet on 2026-09-25.
	for _, in := range tx.Inputs {
		if extended {
			prefix = in.ExtendedBytes(false, prefix)
		} else {
			prefix = in.Bytes(false, prefix)
		}
	}

	b.prefix = prefix

	if _, err := b.currentSink.Write(prefix); err != nil {
		return nil, b.fail(errors.NewStorageError("[blockStreamBuilder] failed writing a transaction to subtree data", err))
	}

	b.begun = true
	b.begunExtended = extended

	return b.currentSink, nil
}

// extendedMarker follows the version in an extended transaction.
var extendedMarker = []byte{0x00, 0x00, 0x00, 0x00, 0x00, 0xEF}

// AddStreamedTx finishes a transaction the block stream read, with its size on the wire. When
// BeginTx returned a writer the transaction is already in the data file, and some of its output
// scripts may be placeholders, so its size must come from the wire rather than from the
// transaction itself.
func (b *blockStreamBuilder) AddStreamedTx(tx *bt.Tx, txHash *chainhash.Hash, size uint64) error {
	return b.addTx(tx, txHash, size)
}

func (b *blockStreamBuilder) addTx(tx *bt.Tx, txHash *chainhash.Hash, size uint64) error {
	streamed := b.begun
	b.begun = false

	if b.failed != nil {
		return b.failed
	}

	if tx == nil || txHash == nil {
		return b.fail(errors.NewProcessingError("[blockStreamBuilder] nil transaction at index %d", b.seen))
	}

	if b.seen >= b.txCount {
		return b.fail(errors.NewBlockInvalidError("[blockStreamBuilder] peer sent more transactions than the %d it declared", b.txCount))
	}

	// Memoise the hash the caller already computed, before anything below can
	// force it to be recomputed. go-bt's TxIDChainHash returns a cached hash
	// only after SetTxHash has been called; otherwise it re-serialises the
	// whole transaction and double-hashes it on every call, and never caches
	// that result itself. Both currentData.AddTx and
	// currentMeta.SetTxInpointsFromTx below call TxIDChainHash, so without
	// this line every transaction is fully re-serialised twice per AddTx. The
	// same pattern in block validation's extend stage, over a
	// 100,001-transaction block, cost two full passes over 3.44 GB on one
	// goroutine — 17.5 microseconds and 41 KB allocated per call for a 33 KB
	// transaction (see services/blockvalidation/quick_validate.go,
	// "TxIDChainHash never populates its own cache"). Production does not hit
	// this: createTxMap calls SetTxHash from the wire hash before handing
	// transactions on.
	tx.SetTxHash(txHash)

	if b.dedup != nil {
		// The value is this transaction's position after the coinbase. It is b.seen-1 and not
		// b.dedup.Length(): the two are always equal here, because the coinbase is counted in
		// seen but never put, every put precedes the seen++ below, and a failure between them
		// kills the builder so no later put can see them apart. Length() on the split map sums
		// 1,025 bucket counts on every call, which is once per transaction; on mainnet that was
		// a fifth of teranode's CPU.
		if err := b.dedup.Put(*txHash, uint64(b.seen-1)); err != nil { //nolint:gosec // seen is at least 1 here
			// go-tx-map's own in-memory implementations wrap their exported
			// sentinel txmap.ErrHashAlreadyExists (tx_map.go:132) with %w, so
			// errors.Is unwraps it correctly — confirmed against the pinned
			// go-tx-map version, and matched by the library's own test at
			// tx_map_test.go:224. The disk-backed model.DiskTxMapUint64 instead
			// returns teranode's errors.ErrTxExists directly. Checking both
			// keeps this a BlockInvalidError (peer misbehaviour) rather than a
			// generic processing error regardless of which concrete
			// txmap.TxMap a future caller supplies; collapsing to only one
			// classifies a genuine duplicate as a transient fault the moment
			// the other map's wording ever changes.
			if errors.Is(err, errors.ErrTxExists) || errors.Is(err, txmap.ErrHashAlreadyExists) {
				// ErrBlockBodyMismatch inside the verdict: a duplicate is the
				// peer's bytes, judged on the transaction itself, SV Node's
				// bad-txns-duplicate (CorruptionOrDoS). One of the three sites
				// that may raise the marker; see pipelineBlockSink's producer
				// rule.
				return b.fail(errors.NewBlockInvalidError("[blockStreamBuilder] block contains duplicate transaction %s (CVE-2012-2459)", txHash, errors.ErrBlockBodyMismatch))
			}

			return b.fail(errors.NewProcessingError("[blockStreamBuilder] failed recording transaction %s for duplicate detection", txHash, err))
		}
	}

	nodeIdx := b.current.Length()

	// Extend what this block can answer for itself. Every input whose parent
	// went past earlier in this same block is filled in here, for the cost of a
	// map lookup: the parent's outputs are already in hand and no store is
	// touched. Anything else is left standard, and the reader re-extends it on
	// demand the way it already does for an out-of-block parent. A streamed
	// transaction was extended by BeginTx, before its outputs were read.
	extended := b.begunExtended
	if !streamed {
		extended = b.extendFromBlock(tx)
	}

	// A fee is only real when every input is extended: a partial extension
	// cannot produce one, and a wrong fee is worse than no fee. Zero stays the
	// default otherwise. That default is safe at every height:
	// newSubtreeWriter/newSubtreeWriterUnresolvedHeight (subtree_writer.go)
	// write every subtree from this path as FileTypeSubtreeToCheck, never the
	// already-validated FileTypeSubtree, so the route that validates the block
	// writes its own FileTypeSubtree with fees it derived itself before any
	// consensus check reads one (ValidateSubtreeInternal rebuilds the nodes
	// from tx meta on the full route; writeSubtreeFilesFromTxs on the unified
	// route) — exactly as for a subtree fetched whole from a peer, which also
	// carries no fee of its own until that same re-derivation runs. What
	// stamping the real fee here buys is work that re-derivation no longer has
	// to do, and a transaction that already arrives extended for every
	// consumer downstream.
	var fee uint64

	// calculateTransactionFee's error return is not propagated, unlike its call
	// in the production subtree builder (createSubtrees, handle_block.go),
	// where the same error is fatal for the block. That divergence is
	// deliberate here, not an oversight: with extended == true the "not
	// extended" branch of that error is unreachable, so what can still come
	// back is only its input-less-than-output case, and the fee this builder
	// stamps is provisional in every case — subtree validation recomputes it
	// from transaction metadata before any consensus check reads it. Falling
	// back to the same zero used for a miss costs nothing that path does not
	// already re-derive; failing the whole block over a number about to be
	// thrown away would not.
	if extended {
		if f, feeErr := calculateTransactionFee(tx); feeErr == nil && f > 0 {
			fee = f
		}
	}

	if err := b.current.AddNode(*txHash, fee, size); err != nil {
		return b.fail(errors.NewSubtreeError("[blockStreamBuilder] failed adding transaction %s to subtree %d", txHash, b.emitted, err))
	}

	// Streamed when there is a sink: written now and let go, not held until the subtree
	// fills. Holding them kept gigabytes of parsed scripts live on mainnet.
	if b.currentSink != nil {
		// A streamed transaction is already in the file: BeginTx wrote its start and the
		// stream copied the rest.
		if !streamed {
			if err := b.currentSink.WriteTx(tx); err != nil {
				return b.fail(errors.NewStorageError("[blockStreamBuilder] failed writing transaction %s to subtree data", txHash, err))
			}
		}
	} else if err := b.currentData.AddTx(tx, nodeIdx); err != nil {
		return b.fail(errors.NewTxError("[blockStreamBuilder] failed adding transaction %s to subtree data", txHash, err))
	}

	if err := b.currentMeta.SetTxInpointsFromTx(tx); err != nil {
		return b.fail(errors.NewTxError("[blockStreamBuilder] failed adding transaction %s to subtree meta", txHash, err))
	}

	b.seen++

	// Remembered only now, after this transaction has already been extended
	// (or not) from what came before it: a transaction must not extend from
	// its own outputs.
	b.rememberOutputs(*txHash, tx)

	// The final subtree is never auto-emitted here, even when a transaction
	// fills it exactly: Finish is the only caller allowed to emit it. Without
	// this guard, a block whose transaction count divides evenly into the
	// partition (e.g. 20 leaves as 8+8+4) fills the last subtree on the final
	// AddTx call and emits it mid-stream, which is indistinguishable from a
	// truncated block that happened to stop at the right length. Deferring to
	// Finish keeps one place responsible for deciding the stream is complete.
	if b.current.Length() >= b.currentCap && b.emitted < b.subtreeCount-1 {
		if err := b.emitCurrent(); err != nil {
			return err
		}
	}

	return nil
}

// extendFromBlock fills in every input whose parent appeared earlier in this
// block, and reports whether the transaction ended up fully extended.
//
// It never reaches a store. That is the point: this runs on the peer's read
// goroutine, and a lookup per input there would put the socket behind the UTXO
// store.
func (b *blockStreamBuilder) extendFromBlock(tx *bt.Tx) bool {
	if tx.IsCoinbase() {
		return false
	}

	full := true

	for _, in := range tx.Inputs {
		if in.PreviousTxScript != nil {
			continue
		}

		outputs, ok := b.recentOutputs[*in.PreviousTxIDChainHash()]
		if !ok || int(in.PreviousTxOutIndex) >= len(outputs) {
			full = false

			continue
		}

		parent := outputs[in.PreviousTxOutIndex]
		if parent == nil {
			// An output that can never be spent is not remembered; a child spending it
			// is invalid and is left for validation to refuse.
			full = false

			continue
		}

		in.PreviousTxScript = parent.LockingScript
		in.PreviousTxSatoshis = parent.Satoshis
	}

	return full
}

// rememberOutputs records this transaction's outputs for the children that
// follow it in this block, evicting the oldest once the window is full in
// transactions or in outputs. A transaction with more outputs than the whole
// window is not remembered: its children are extended later, like any child
// of a parent the window has dropped.
func (b *blockStreamBuilder) rememberOutputs(txHash chainhash.Hash, tx *bt.Tx) {
	if len(tx.Outputs) > b.recentOutputLimit {
		return
	}

	if b.recentOutputs == nil {
		b.recentOutputs = make(map[chainhash.Hash][]*bt.Output, b.recentLimit)
	}

	if previous, ok := b.recentOutputs[txHash]; ok {
		// Not reachable past the duplicate check, but the count must not drift.
		b.recentOutputCount -= len(previous)
	}

	b.recentOutputs[txHash] = spendableOutputs(tx.Outputs)
	b.recentOutputCount += len(tx.Outputs)
	b.recentOrder = append(b.recentOrder, txHash)

	for len(b.recentOrder) > b.recentLimit || b.recentOutputCount > b.recentOutputLimit {
		oldest := b.recentOrder[0]
		b.recentOutputCount -= len(b.recentOutputs[oldest])
		delete(b.recentOutputs, oldest)
		b.recentOrder = b.recentOrder[1:]
	}
}

// emitCurrent hands the completed subtree to the caller, folds its root into the
// accumulator, and drops every reference to it.
func (b *blockStreamBuilder) emitCurrent() error {
	isLast := b.emitted == b.subtreeCount-1

	if err := b.emit(b.emitted, b.current, b.currentData, b.currentMeta); err != nil {
		return b.fail(err)
	}

	if err := b.acc.Add(b.current, isLast); err != nil {
		return b.fail(err)
	}

	b.subtreeHashes = append(b.subtreeHashes, *b.current.RootHash())
	b.emitted++

	b.current = nil
	b.currentData = nil
	b.currentSink = nil
	b.currentMeta = nil

	if b.emitted < b.subtreeCount {
		return b.startSubtree()
	}

	return nil
}

// Finish emits any partial final subtree and returns the block's merkle root
// together with the subtree root hashes in block order.
func (b *blockStreamBuilder) Finish() (*chainhash.Hash, []chainhash.Hash, error) {
	if b.failed != nil {
		return nil, nil, b.failed
	}

	// A processing error, not an invalid block: this guards the caller's
	// contract, not the peer's bytes. The builder is told the count up front and
	// fed by its caller, and the one production caller, pipelineBlockSink, only
	// reaches Finish after the stream reported errBlockTxStreamDone, which it
	// does only once every declared transaction was read; a body that ends
	// early is reported by the stream itself, before Finish, with the verdict
	// that fits where it ended (block_tx_stream.go endOfBody). So a count this
	// check finds short is a caller that stopped feeding, which is ours.
	if b.seen != b.txCount {
		return nil, nil, b.fail(errors.NewProcessingError("[blockStreamBuilder] stream ended after %d of the %d transactions it declared", b.seen, b.txCount))
	}

	if b.current != nil && b.current.Length() > 0 {
		if err := b.emitCurrent(); err != nil {
			return nil, nil, err
		}
	}

	root, err := b.acc.Root()
	if err != nil {
		return nil, nil, b.fail(err)
	}

	return root, b.subtreeHashes, nil
}

// SubtreeHashes returns the subtree root hashes emitted so far, in block order.
func (b *blockStreamBuilder) SubtreeHashes() []chainhash.Hash {
	return b.subtreeHashes
}

// fail latches the first error. Once a block has failed, there is no second
// source for the subtree files it was writing, so continuing would leave a block
// whose artefacts are incomplete rather than absent.
func (b *blockStreamBuilder) fail(err error) error {
	if b.failed == nil {
		b.failed = err

		if b.currentSink != nil {
			b.currentSink.Abort()
		}

		b.current = nil
		b.currentData = nil
		b.currentSink = nil
		b.currentMeta = nil
	}

	return b.failed
}

// spendableOutputs returns outputs with every OP_FALSE OP_RETURN output replaced by nil, keeping
// positions so a child's output index still lines up. Such an output can never be spent in any
// era, so no child can extend from it, and at these heights they carry most of a block's bytes:
// remembering them kept their scripts live for the whole extension window. The slice is new, so
// the transaction's own outputs are not changed.
func spendableOutputs(outputs []*bt.Output) []*bt.Output {
	kept := make([]*bt.Output, len(outputs))

	for i, out := range outputs {
		if out != nil && out.LockingScript != nil && len(*out.LockingScript) >= 2 &&
			(*out.LockingScript)[0] == bscript.OpFALSE && (*out.LockingScript)[1] == bscript.OpRETURN {
			continue
		}

		kept[i] = out
	}

	return kept
}
