package aerospike

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"hash"
	"io"
	"math"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/stores/utxo"
)

// externalOutputs is an external parent's outputs in the form the outpoint lookups read them:
// one table entry per output index and one slab holding the kept locking scripts back to back,
// except that a script of sharedScriptBytes or more has its own allocation in large.
// Neither the table nor the slab holds a pointer, so a cached parent costs the garbage collector
// those two objects plus one per large script to mark,
// where a decoded *bt.Tx costs about three per output (the Output, its script header and the
// script). A fan-out parent of 180,000 outputs was about half a million objects per decode.
//
// An index past the end, or one whose output the parent's era rule drops as provably
// unspendable, has no output.
type externalOutputs struct {
	slots   []externalOutputSlot
	scripts []byte
	large   map[int][]byte

	// held is measureHeldBytes, taken once when the outputs are built, so the cache weighs an
	// entry without walking its outputs under its locks.
	held int64
}

// externalOutputSlot is one output: its value and where its script sits in the slab (start is
// unused for a script in large).
// length is absentOutput for an output the store never held.
type externalOutputSlot struct {
	satoshis uint64
	start    uint64
	length   uint64
}

const absentOutput = math.MaxUint64

// sharedScriptBytes is the script length from which a script gets its own allocation, which every
// lookup of it shares.
const sharedScriptBytes = 64 << 10

// maxExternalBlobRead is the largest blob read whole. Above it, or when the reader cannot say
// how much is left, a lookup takes the decoding reader instead, so neither a corrupt reported
// size nor trailing bytes in an unsized stream make one buffer of that size. The largest external
// transaction on mainnet-aero on 2026-12-06 was 176 MB.
var maxExternalBlobRead = 1 << 30

// output returns output vout, or nil when the parent has no such output. A script in the slab is
// copied, so a child holding it does not hold the slab. A large script is shared, so many inputs
// claiming one large output do not each copy it, and a child holding it holds nothing else of
// the parent. Its capacity ends at its length, so an append cannot write into it.
func (e *externalOutputs) output(vout uint32) *bt.Output {
	if e == nil || uint64(vout) >= uint64(len(e.slots)) {
		return nil
	}

	slot := e.slots[vout]
	if slot.length == absentOutput {
		return nil
	}

	var script bscript.Script

	if slot.length >= sharedScriptBytes {
		shared := e.large[int(vout)]
		script = shared[:len(shared):len(shared)]
	} else {
		script = bytes.Clone(e.scripts[slot.start : slot.start+slot.length])
	}

	return &bt.Output{Satoshis: slot.satoshis, LockingScript: &script}
}

// tx returns the outputs as a transaction without inputs, each absent output nil: the shape a
// BatchDecorate read of fields.Outputs gives for an external parent (readExternalForFields).
func (e *externalOutputs) tx() *bt.Tx {
	tx := &bt.Tx{Outputs: make([]*bt.Output, len(e.slots))}

	for i := range e.slots {
		tx.Outputs[i] = e.output(uint32(i)) //nolint:gosec // the table is sized from a count that fits in uint32
	}

	return tx
}

// onceScriptBytes is the script length from which oncePerIndex answers an index once. Below it
// each input keeps its own copy, under 200 bytes with the output and slice header around it, and
// P2PKH, P2SH and P2PK scripts are all shorter, so a consolidation spending thousands builds no map.
const onceScriptBytes = 128

// oncePerIndex returns a lookup that answers an index whose script output copies, and is at least
// onceScriptBytes, once, handing every later lookup of it the same output. Without it many inputs
// claiming one output each held their own copy: about 100,000 sendrawtransaction inputs on one
// script just under sharedScriptBytes held 6 to 8 GiB.
func (e *externalOutputs) oncePerIndex() func(vout uint32) *bt.Output {
	var answered map[uint32]*bt.Output

	return func(vout uint32) *bt.Output {
		if !e.copiesScript(vout) {
			return e.output(vout)
		}

		if out, ok := answered[vout]; ok {
			return out
		}

		out := e.output(vout)

		if answered == nil {
			answered = make(map[uint32]*bt.Output)
		}

		answered[vout] = out

		return out
	}
}

// copiesScript reports whether output copies vout's script out of the slab and the script is at
// least onceScriptBytes.
func (e *externalOutputs) copiesScript(vout uint32) bool {
	if e == nil || uint64(vout) >= uint64(len(e.slots)) {
		return false
	}

	length := e.slots[vout].length

	return length != absentOutput && length >= onceScriptBytes && length < sharedScriptBytes
}

// Sizes heldBytes counts: one table entry and a map entry for a large script.
const (
	externalOutputSlotBytes  = 24
	largeScriptEntryBytes    = 48
	externalOutputsBaseBytes = 96
)

// heldBytes is about how many bytes e keeps live: what externalOutputsCache weighs it at.
func (e *externalOutputs) heldBytes() int64 {
	if e == nil {
		return 0
	}

	return e.held
}

// measureHeldBytes counts what heldBytes reports.
func (e *externalOutputs) measureHeldBytes() int64 {
	held := int64(externalOutputsBaseBytes) + int64(cap(e.slots))*externalOutputSlotBytes + int64(cap(e.scripts))

	for _, script := range e.large {
		held += largeScriptEntryBytes + int64(cap(script))
	}

	return held
}

// externalParentOutputs returns the outputs of the external parent previousTxHash for outpoint
// resolution. creationHeight is the parent's earliest mined height and selects the era rule
// (see creationHeightFromBlockHeights). The result is cached for ten seconds by txid and era,
// and a parent with fewer than two live outputs is not cached, because nothing else will ask
// for it. The cache is bounded by heldBytes, so a parent larger than its whole budget is
// returned and not kept. opened, when set, is the parent's file already open
// (readIndexedOutputs); it is read or closed here.
func (s *Store) externalParentOutputs(ctx context.Context, previousTxHash chainhash.Hash, creationHeight uint32) (*externalOutputs, error) {
	return s.externalParentOutputsFrom(ctx, previousTxHash, creationHeight, nil)
}

// externalParentOutputsFrom is externalParentOutputs reading from opened when it is set.
func (s *Store) externalParentOutputsFrom(ctx context.Context, previousTxHash chainhash.Hash, creationHeight uint32, opened *openedExternal) (*externalOutputs, error) {
	if s.externalOutputsCache == nil {
		outputs, _, err := s.readExternalOutputsFrom(ctx, previousTxHash, creationHeight, opened)

		return outputs, err
	}

	key := outpointsCacheKey{txid: previousTxHash, preGenesis: creationHeight < s.settings.ChainCfgParams.GenesisActivationHeight}

	// Another lookup may fill the cache first, and then this file is not read. A lookup that waits
	// for another's read closes it first: its file permit may be the one that read needs. A retry
	// after a cancelled leader opens the file again.
	closeOpened := func() {
		opened.close()
		opened = nil
	}
	defer closeOpened()

	fetch := func() (*externalOutputs, bool, error) {
		file := opened
		opened = nil

		outputs, live, err := s.readExternalOutputsFrom(ctx, previousTxHash, creationHeight, file)
		if err != nil {
			if ctx.Err() != nil {
				return nil, false, &cancelledExternalRead{err: err}
			}

			return nil, false, err
		}

		return outputs, live >= 2, nil
	}

	for {
		outputs, err := s.externalOutputsCache.GetOrSetBeforeWait(key, fetch, closeOpened)

		var cancelled *cancelledExternalRead
		if !errors.As(err, &cancelled) {
			return outputs, err
		}

		if ctx.Err() != nil {
			return nil, cancelled.err
		}
		// Another caller led the read and was cancelled, handing its error to this
		// still-active caller. Its flight has ended, so read again.
	}
}

// cancelledExternalRead is the error of an external parent read whose caller was cancelled. A
// caller waiting on that read retries on it, and returns any other error, a blob store's own
// timeout included.
type cancelledExternalRead struct {
	err error
}

// Error is the cancelled read's error. There is no Unwrap: externalParentOutputs returns err, never
// this wrapper, and errors.As would convert a wrapped teranode error to its gRPC form.
func (e *cancelledExternalRead) Error() string { return e.err.Error() }

// readExternalOutputs reads the external blob of previousTxHash and keeps its outputs as
// externalOutputs, with the live-output count. It reads the same blob as
// readExternalTransaction, with the same fallback to the outputs-only file when the full
// transaction is absent, and gives the same answers to the same faults: a full transaction is
// re-hashed against its key, an outputs file must declare its key, and a blob that does not
// parse is a storage fault. When the reader reports a size within maxExternalBlobRead, nothing
// is decoded into objects: the blob is read into one buffer and parsed in place, and a full
// transaction is hashed as it is parsed. Otherwise the lookup takes the decoding reader
// (decodedExternalOutputs).
func (s *Store) readExternalOutputs(ctx context.Context, previousTxHash chainhash.Hash, creationHeight uint32) (*externalOutputs, int, error) {
	return s.readExternalOutputsFrom(ctx, previousTxHash, creationHeight, nil)
}

// readExternalOutputsFrom is readExternalOutputs reading opened, when it is set: the file already
// open at the start of its body, read instead of opening it again, and closed here.
func (s *Store) readExternalOutputsFrom(ctx context.Context, previousTxHash chainhash.Hash, creationHeight uint32, opened *openedExternal) (*externalOutputs, int, error) {
	countExternalOutputRead("whole")

	fileType := fileformat.FileTypeTx

	var (
		reader io.ReadCloser
		err    error
	)

	if opened != nil {
		reader, fileType = opened.reader, opened.fileType
	} else {
		reader, err = s.externalStore.GetIoReader(ctx, previousTxHash[:], fileType)
	}

	if err != nil {
		// Only absence falls back, for the reason given in readExternalTransaction.
		if !errors.Is(err, errors.ErrNotFound) {
			return nil, 0, errors.NewStorageError("[readExternalOutputs][%s] could not read tx from external store", previousTxHash.String(), err)
		}

		fileType = fileformat.FileTypeOutputs

		reader, err = s.externalStore.GetIoReader(ctx, previousTxHash[:], fileType)
		if err != nil {
			return nil, 0, errors.NewStorageError("[readExternalOutputs][%s] could not get tx from external store", previousTxHash.String(), err)
		}
	}
	blob, decode, err := readBlob(reader, maxExternalBlobRead)

	// Closed before the decoding reader opens the blob again, so a lookup never holds two
	// of the blob store's read permits.
	_ = reader.Close()

	if err != nil {
		return nil, 0, errors.NewStorageError("[readExternalOutputs][%s] could not read tx from stream", previousTxHash.String(), err)
	}

	if decode {
		return s.decodedExternalOutputs(ctx, previousTxHash, creationHeight)
	}

	genesisHeight := s.settings.ChainCfgParams.GenesisActivationHeight

	if fileType == fileformat.FileTypeTx {
		return txBlobOutputs(previousTxHash, blob, creationHeight, genesisHeight)
	}

	return outputsBlobOutputs(previousTxHash, blob, creationHeight, genesisHeight, maxExternalOutputCount(s.settings))
}

// readBlob reads the rest of r into one buffer sized from how much r says is left. It reads
// nothing and reports decode when r cannot say, or says more than limit.
func readBlob(r io.Reader, limit int) (blob []byte, decode bool, err error) {
	n, known, err := remainingBlobBytes(r)
	if err != nil {
		return nil, false, err
	}

	if !known || n > limit {
		return nil, true, nil
	}

	blob = make([]byte, n)
	if _, err = io.ReadFull(r, blob); err != nil {
		return nil, false, err
	}

	return blob, false, nil
}

// decodedExternalOutputs reads previousTxHash through the decoding reader, for a blob too large
// or unsized for the in-place parse, and keeps its outputs in the same table and slab, with the
// same era rule. A large kept script keeps the decode's own allocation unless it sits in the
// decode's arena (decodeOwnTxBlob), which would pin the scripts dropped beside it, so the
// decoded transaction is garbage once this returns and no large script is copied twice.
func (s *Store) decodedExternalOutputs(ctx context.Context, previousTxHash chainhash.Hash, creationHeight uint32) (*externalOutputs, int, error) {
	tx, arenaLen, err := s.readExternalTransaction(ctx, previousTxHash, true)
	if err != nil {
		return nil, 0, err
	}

	genesisHeight := s.settings.ChainCfgParams.GenesisActivationHeight
	slots := make([]externalOutputSlot, len(tx.Outputs))
	kept := 0

	for i, out := range tx.Outputs {
		// A nil entry is an output an outputs-only file does not hold.
		if out == nil || !utxo.ShouldStoreOutputAsUTXO(out, creationHeight, genesisHeight) {
			slots[i].length = absentOutput

			continue
		}

		slots[i] = externalOutputSlot{satoshis: out.Satoshis, length: uint64(len(decodedScript(out)))}
		kept++
	}

	return packSlots(slots, func(i int) []byte {
		script := decodedScript(tx.Outputs[i])
		if arenaLen > 0 && len(script) >= sharedScriptBytes && 2*len(script) >= arenaLen {
			return bytes.Clone(script)
		}

		return script
	}, true), kept, nil
}

// decodedScript is out's locking script, or nil when it has none.
func decodedScript(out *bt.Output) []byte {
	if out.LockingScript == nil {
		return nil
	}

	return *out.LockingScript
}

// blobCursor reads fields out of a blob held in memory. A read past the end, or a varint
// that is not minimally encoded, sets short, moves pos to the end and returns nothing, so a parse
// runs to its end and checks short once. nonMinimal says which of the two stopped it.
type blobCursor struct {
	blob       []byte
	pos        int
	short      bool
	nonMinimal bool
}

func (c *blobCursor) take(n uint64) []byte {
	if c.short || n > uint64(len(c.blob)-c.pos) {
		c.short = true
		c.pos = len(c.blob)

		return nil
	}

	start := c.pos
	c.pos += int(n)

	return c.blob[start:c.pos]
}

// varInt reads a varint and refuses one wider than its value needs, as bt.VarInt.ReadFrom
// does, so the decoding reader and this parse agree on a blob with a varint written too wide.
// The one-byte form, nearly every varint in a transaction, is read here without a call.
func (c *blobCursor) varInt() uint64 {
	if pos := c.pos; pos < len(c.blob) {
		if value := c.blob[pos]; value < 0xfd {
			c.pos = pos + 1

			return uint64(value)
		}
	}

	return c.wideVarInt()
}

// wideVarInt reads a varint whose prefix is 0xfd, 0xfe or 0xff, for varInt.
func (c *blobCursor) wideVarInt() uint64 {
	prefix := c.take(1)
	if prefix == nil {
		return 0
	}

	var value, least uint64

	switch prefix[0] {
	case 0xfd:
		b := c.take(2)
		if b == nil {
			return 0
		}

		value, least = uint64(binary.LittleEndian.Uint16(b)), 0xfd
	case 0xfe:
		b := c.take(4)
		if b == nil {
			return 0
		}

		value, least = uint64(binary.LittleEndian.Uint32(b)), math.MaxUint16+1
	case 0xff:
		b := c.take(8)
		if b == nil {
			return 0
		}

		value, least = binary.LittleEndian.Uint64(b), math.MaxUint32+1
	default:
		return uint64(prefix[0])
	}

	if value < least {
		c.short = true
		c.nonMinimal = true
		c.pos = len(c.blob)

		return 0
	}

	return value
}

func (c *blobCursor) remaining() uint64 {
	return uint64(len(c.blob) - c.pos)
}

// txHasher hashes a transaction's standard serialisation as a blob is parsed. buf lives in the
// struct, allocated once, because a stack buffer passed to hash.Hash.Write escapes, and that
// was one allocation per output.
type txHasher struct {
	h   hash.Hash
	buf [9]byte
}

func (t *txHasher) write(b []byte) {
	_, _ = t.h.Write(b)
}

// writeVarInt hashes n in its minimal encoding, which is what bt.Tx.Bytes writes, so the hash
// matches the re-serialising re-hash of readExternalTransaction byte for byte.
func (t *txHasher) writeVarInt(n uint64) {
	buf := &t.buf

	switch {
	case n < 0xfd:
		buf[0] = byte(n)
		t.write(buf[:1])
	case n <= math.MaxUint16:
		buf[0] = 0xfd
		binary.LittleEndian.PutUint16(buf[1:], uint16(n))
		t.write(buf[:3])
	case n <= math.MaxUint32:
		buf[0] = 0xfe
		binary.LittleEndian.PutUint32(buf[1:], uint32(n))
		t.write(buf[:5])
	default:
		buf[0] = 0xff
		binary.LittleEndian.PutUint64(buf[1:], n)
		t.write(buf[:9])
	}
}

// minOutputBytes is the smallest serialised output: eight bytes of value and a one-byte length.
const minOutputBytes = 9

// txBlobOutputs parses a full transaction blob, standard or extended, the way bt.Tx.ReadFrom
// does, and hashes its standard serialisation as it goes. A blob that does not hash to key is
// refused: see readExternalTransaction for why that is a storage fault and never a transaction
// fault.
func txBlobOutputs(key chainhash.Hash, blob []byte, creationHeight, genesisHeight uint32) (*externalOutputs, int, error) {
	c := &blobCursor{blob: blob}
	h := &txHasher{h: sha256.New()}

	h.write(c.take(4))

	inputCount := c.varInt()
	extended := false

	var (
		outputCount     uint64
		haveOutputCount bool
	)

	if inputCount == 0 && !c.short {
		outputCount = c.varInt()
		haveOutputCount = true

		if outputCount == 0 && !c.short {
			lockTime := c.take(4)
			if lockTime != nil && binary.BigEndian.Uint32(lockTime) != 0xEF {
				// A transaction with neither inputs nor outputs.
				h.writeVarInt(0)
				h.writeVarInt(0)
				h.write(lockTime)

				return finishTxBlob(key, h, c, nil, nil, 0)
			}

			extended = true
			haveOutputCount = false
			inputCount = c.varInt()
		}
	}

	h.writeVarInt(inputCount)

	for i := uint64(0); i < inputCount && !c.short; i++ {
		h.write(c.take(36))

		unlockingLen := c.varInt()
		h.writeVarInt(unlockingLen)
		h.write(c.take(unlockingLen))
		h.write(c.take(4))

		if extended {
			c.take(8)
			c.take(c.varInt())
		}
	}

	if !haveOutputCount {
		outputCount = c.varInt()
	}

	if c.short || outputCount > c.remaining()/minOutputBytes {
		return nil, 0, txBlobFault(key, c, "blob ends before its outputs")
	}

	h.writeVarInt(outputCount)

	// The outputs are walked once before the table is sized, so a corrupt count that the blob
	// does not hold is refused before a table of that many entries is allocated.
	outputsStart := c.pos

	for i := uint64(0); i < outputCount && !c.short; i++ {
		c.take(8)
		c.take(c.varInt())
	}

	if c.short {
		return nil, 0, txBlobFault(key, c, "blob ends before its outputs")
	}

	c.pos = outputsStart

	slots := make([]externalOutputSlot, outputCount)

	kept := 0

	for i := range slots {
		satoshis := c.take(8)
		scriptLen := c.varInt()
		start := c.pos
		script := c.take(scriptLen)

		if c.short {
			break
		}

		h.write(satoshis)
		h.writeVarInt(scriptLen)
		h.write(script)

		slots[i] = keptSlot(binary.LittleEndian.Uint64(satoshis), script, start, creationHeight, genesisHeight)
		if slots[i].length != absentOutput {
			kept++
		}
	}

	h.write(c.take(4))

	return finishTxBlob(key, h, c, slots, blob, kept)
}

// finishTxBlob checks the parse ran to the locktime and the hash matches key, then moves the
// kept scripts out of blob, so the blob is garbage once this returns.
func finishTxBlob(key chainhash.Hash, h *txHasher, c *blobCursor, slots []externalOutputSlot, blob []byte, kept int) (*externalOutputs, int, error) {
	if c.short {
		return nil, 0, txBlobFault(key, c, "blob is truncated")
	}

	first := h.h.Sum(nil)
	if txid := chainhash.Hash(sha256.Sum256(first)); txid != key {
		return nil, 0, errors.NewStorageError("[readExternalOutputs][%s] external tx does not hash to the key it was stored under (got %s) — stale, rotted or mis-keyed blob", key.String(), txid.String())
	}

	return packSlots(slots, blobScripts(slots, blob), false), kept, nil
}

// txBlobFault is the storage fault for a transaction blob the parse stopped in, saying why.
func txBlobFault(key chainhash.Hash, c *blobCursor, short string) error {
	if c.nonMinimal {
		return errors.NewStorageError("[readExternalOutputs][%s] could not read tx from stream: a varint is not minimally encoded", key.String())
	}

	return errors.NewStorageError("[readExternalOutputs][%s] could not read tx from stream: %s", key.String(), short)
}

// keptSlot applies the era rule create used (utxo.ShouldStoreOutputAsUTXO) to one output whose
// script sits at start in the blob, and returns its slot with start still a blob offset.
func keptSlot(satoshis uint64, script []byte, start int, creationHeight, genesisHeight uint32) externalOutputSlot {
	if !utxo.ShouldStoreScriptAsUTXO(script, creationHeight, genesisHeight) {
		return externalOutputSlot{length: absentOutput}
	}

	return externalOutputSlot{satoshis: satoshis, start: uint64(start), length: uint64(len(script))} //nolint:gosec // start is a slice offset, never negative
}

// blobScripts returns, for packSlots, the script of slot i while its start is still an offset
// into blob.
func blobScripts(slots []externalOutputSlot, blob []byte) func(i int) []byte {
	return func(i int) []byte { return blob[slots[i].start : slots[i].start+slots[i].length] }
}

// packSlots copies each kept script, read through scriptOf, into one exactly sized slab, and points
// the slots at the copies. A script of sharedScriptBytes or more gets its own allocation instead:
// a copy, or, when ownLarge, the slice scriptOf returns, which must then share memory with nothing
// else the caller drops.
func packSlots(slots []externalOutputSlot, scriptOf func(i int) []byte, ownLarge bool) *externalOutputs {
	var slabBytes uint64

	for _, slot := range slots {
		if slot.length != absentOutput && slot.length < sharedScriptBytes {
			slabBytes += slot.length
		}
	}

	parent := &externalOutputs{slots: slots, scripts: make([]byte, 0, slabBytes)}

	for i := range slots {
		if slots[i].length == absentOutput {
			continue
		}

		script := scriptOf(i)

		if slots[i].length >= sharedScriptBytes {
			if parent.large == nil {
				parent.large = make(map[int][]byte)
			}

			if ownLarge {
				parent.large[i] = script // retain capacity so measureHeldBytes charges the backing allocation
			} else {
				parent.large[i] = bytes.Clone(script)
			}

			continue
		}

		slots[i].start = uint64(len(parent.scripts))
		parent.scripts = append(parent.scripts, script...)
	}

	parent.held = parent.measureHeldBytes()

	return parent
}

// outputsRecordBytes is the fixed part of one record in an outputs-only blob: a four-byte
// index, an eight-byte value and a four-byte script length (utxopersister.UTXO).
const outputsRecordBytes = 16

// outputsBlobOutputs parses an outputs-only blob (utxopersister.UTXOWrapper: txid, height,
// record count, then the records). It cannot be re-hashed; it must declare key as its txid, the
// same check readExternalTransaction makes. As there, the table is sized from the highest index
// and refused at or beyond bound, so a flipped bit in an index cannot force a huge allocation.
func outputsBlobOutputs(key chainhash.Hash, blob []byte, creationHeight, genesisHeight uint32, bound uint64) (*externalOutputs, int, error) {
	c := &blobCursor{blob: blob}

	declared := c.take(32)
	c.take(4) // height and coinbase flag
	countBytes := c.take(4)

	if c.short {
		return nil, 0, errors.NewStorageError("[readExternalOutputs][%s] could not read outputs from reader: blob is truncated", key.String())
	}

	if txid := chainhash.Hash(declared); txid != key {
		return nil, 0, errors.NewStorageError("[readExternalOutputs][%s] external outputs blob declares a different txid (got %s) — stale, rotted or mis-keyed blob", key.String(), txid.String())
	}

	count := uint64(binary.LittleEndian.Uint32(countBytes))
	if count > c.remaining()/outputsRecordBytes {
		return nil, 0, errors.NewStorageError("[readExternalOutputs][%s] could not read outputs from reader: blob ends before its %d records", key.String(), count)
	}

	recordsStart := c.pos

	var maxIndex uint32

	for i := uint64(0); i < count && !c.short; i++ {
		record := c.take(outputsRecordBytes)
		if record == nil {
			break
		}

		if index := binary.LittleEndian.Uint32(record[0:4]); index > maxIndex {
			maxIndex = index
		}

		c.take(uint64(binary.LittleEndian.Uint32(record[12:16])))
	}

	if c.short {
		return nil, 0, errors.NewStorageError("[readExternalOutputs][%s] could not read outputs from reader: blob is truncated", key.String())
	}

	if uint64(maxIndex) >= bound {
		return nil, 0, errors.NewStorageError("[readExternalOutputs][%s] external outputs blob declares output index %d, at or beyond the %d-slot reconstruction bound — rotted blob, or a parent larger than this node will rebuild", key.String(), maxIndex, bound)
	}

	// maxIndex+1 slots even for an empty list, as readExternalTransaction sizes it.
	slots := make([]externalOutputSlot, int(maxIndex)+1)
	for i := range slots {
		slots[i].length = absentOutput
	}

	c.pos = recordsStart

	kept := 0

	for i := uint64(0); i < count; i++ {
		record := c.take(outputsRecordBytes)
		start := c.pos
		script := c.take(uint64(binary.LittleEndian.Uint32(record[12:16])))
		index := binary.LittleEndian.Uint32(record[0:4])

		if previous := slots[index]; previous.length != absentOutput {
			// A repeated index: the later record wins, as it does when the records are decoded.
			kept--
		}

		slots[index] = keptSlot(binary.LittleEndian.Uint64(record[4:12]), script, start, creationHeight, genesisHeight)
		if slots[index].length != absentOutput {
			kept++
		}
	}

	return packSlots(slots, blobScripts(slots, blob), false), kept, nil
}
