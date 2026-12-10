package aerospike

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"math"
	"net/url"
	"strings"
	"sync"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/txparse"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lane/audit"
	"github.com/bsv-blockchain/teranode/util/lane/backfill"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
)

// LaneAuditOptions configure AuditLaneCoverage.
type LaneAuditOptions struct {
	Partitions []int // the partitions to scan, each once
	Workers    int   // partitions scanned at once

	// Progress is called after each partition with its number and the records scanned so far, one
	// call at a time.
	Progress func(partition int, scanned int64)

	// External holds the transactions the store keeps outside their records. The parents of an
	// external transaction are counted from it.
	External LaneAuditBlobs

	// ParentSamples is how many records with a counted parent copy have each entry checked against
	// its parent's own position, one record read per parent.
	ParentSamples int

	// Numbering, when set, gets every master record that takes a backfill position, judged from the
	// record's own position and its block, height and subtree-index bins, in the same scan.
	Numbering *backfill.SourceIndex
}

// LaneAuditBlobs is the part of a blob store the audit reads.
type LaneAuditBlobs interface {
	GetIoReader(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (io.ReadCloser, error)
}

// laneAuditBins are the only bins the audit reads. It reads the inputs, to count a record's
// parents, but never the outputs.
var laneAuditBins = []string{
	fields.TxID.String(), fields.IsCoinbase.String(), fields.BlockIDs.String(), fields.Utxos.String(),
	fields.LanePosition.String(), fields.ParentLanePositions.String(), fields.SpendingLanePositions.String(),
	fields.SlotMovesOwed.String(), fields.Inputs.String(), fields.External.String(),
	fields.BlockHeights.String(), fields.SubtreeIdxs.String(),
}

// spentUtxoSize is a spent slot in the utxos bin: the 32-byte utxo hash and 36 bytes of spending
// data. An unspent slot is the hash alone.
const spentUtxoSize = 68

// conversionSlotMarker is the value the conversion leaves in an old spent slot whose spender
// legacy pruning had already deleted. It is a valid position, but no record holds it.
var conversionSlotMarker = lane.Pack(lane.BackfillLane, lane.BackfillSlotSentinel)

// frozenByte fills the spending data of a frozen output (FROZEN_BYTE in teranode.lua).
const frozenByte = 0xFF

// LaneAuditTarget is the namespace and set a store URL names, read as New reads them.
func LaneAuditTarget(storeURL *url.URL) (namespace, set string, err error) {
	return namespaceAndSet(storeURL)
}

// namespaceAndSet reads the namespace and set a store URL names; the set defaults to txmeta. A URL
// that names no namespace is refused.
func namespaceAndSet(storeURL *url.URL) (namespace, set string, err error) {
	namespace = strings.TrimPrefix(storeURL.Path, "/")
	if namespace == "" {
		return "", "", errors.NewConfigurationError("[aerospike] the store URL %s names no namespace", storeURL.Redacted())
	}

	set = storeURL.Query().Get("set")
	if set == "" {
		set = "txmeta"
	}

	return namespace, set, nil
}

// LaneAuditExternalStore opens the blob store a store URL names for external transactions, as New
// opens it, so the audit can count an external transaction's parents from its stored copy.
func LaneAuditExternalStore(logger ulogger.Logger, storeURL *url.URL, tSettings *settings.Settings) (blob.Store, error) {
	return openExternalStore(logger, storeURL, tSettings)
}

// openExternalStore opens the blob store named by a store URL's externalStore argument. Its delete-at
// heights are off: the pruner deletes an external transaction with its record.
func openExternalStore(logger ulogger.Logger, storeURL *url.URL, tSettings *settings.Settings) (blob.Store, error) {
	externalStoreURL, err := parseExternalStoreURL(storeURL.Query().Get("externalStore"))
	if err != nil {
		return nil, err
	}

	return blob.NewStore(logger, externalStoreURL, options.WithDisableDAH(true), options.WithHTTPAuthToken(tSettings.BlobHTTPAuthToken))
}

// laneAuditPartitionCount is the number of partitions an Aerospike namespace has.
const laneAuditPartitionCount = 4096

// AuditLaneCoverage reads every record in opts.Partitions and tallies its lane positions against
// chain: each master record's own position, parent copy and owed slot moves, each page record's
// position against its master's, and the slot of every spent output. A parent copy is counted
// against the record's distinct parents, read from its inputs or its external transaction. It
// writes nothing. Stop teranode first, so the counts are of one state.
func AuditLaneCoverage(ctx context.Context, client *uaerospike.Client, namespace, set string, chain *audit.Chain, opts LaneAuditOptions) (*audit.Tally, error) {
	seen := make(map[int]bool, len(opts.Partitions))

	for _, partition := range opts.Partitions {
		if partition < 0 || partition >= laneAuditPartitionCount || seen[partition] {
			return nil, errors.NewInvalidArgumentError("[lane audit] partition %d is out of range or listed twice", partition)
		}

		seen[partition] = true
	}

	total := audit.NewTally(chain)

	var (
		mu       sync.Mutex
		firstErr error
		scanned  int64
		wg       sync.WaitGroup
	)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	reader := &laneAuditReader{ctx: ctx, client: client, namespace: namespace, set: set, external: opts.External, samples: audit.NewSampler(opts.ParentSamples), numbering: opts.Numbering}

	jobs := make(chan int)

	for i := 0; i < max(opts.Workers, 1); i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for partition := range jobs {
				part, n, err := auditPartition(reader, chain, partition)

				mu.Lock()
				total.Merge(part)
				scanned += n

				if err != nil && firstErr == nil {
					firstErr = err
					cancel()
				}

				if err == nil && opts.Progress != nil {
					opts.Progress(partition, scanned)
				}

				mu.Unlock()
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
		return total, firstErr
	}

	return total, ctx.Err()
}

// laneAuditReader is what the scan of a partition reads with.
type laneAuditReader struct {
	ctx       context.Context
	client    *uaerospike.Client
	namespace string
	set       string
	external  LaneAuditBlobs
	samples   *audit.Sampler
	numbering *backfill.SourceIndex
}

// auditPartition tallies the records of one partition, and writes those that take a backfill
// position to the numbering index when the run builds one.
func auditPartition(r *laneAuditReader, chain *audit.Chain, partition int) (_ *audit.Tally, scanned int64, err error) {
	ctx, client, namespace, set := r.ctx, r.client, r.namespace, r.set

	tally := audit.NewTally(chain)

	var number *backfill.IndexWriter

	if r.numbering != nil {
		number = r.numbering.Writer()

		defer func() {
			if closeErr := number.Close(); closeErr != nil && err == nil {
				err = closeErr
			}
		}()
	}

	stmt := aerospike.NewStatement(namespace, set, laneAuditBins...)

	recordset, aErr := client.QueryPartitions(aerospike.NewQueryPolicy(), stmt, aerospike.NewPartitionFilterByRange(partition, 1))
	if aErr != nil {
		return tally, 0, errors.NewStorageError("could not scan partition %d", partition, aErr)
	}

	defer func() { _ = recordset.Close() }()

	results := recordset.Results()

	for {
		select {
		case <-ctx.Done():
			return tally, scanned, ctx.Err()
		case result, ok := <-results:
			if !ok {
				return tally, scanned, ctx.Err()
			}

			if result.Err != nil {
				return tally, scanned, errors.NewStorageError("scan of partition %d failed", partition, result.Err)
			}

			scanned++

			if err := auditLaneRecord(r, result.Record, tally, chain, number); err != nil {
				return tally, scanned, errors.NewProcessingError("partition %d", partition, err)
			}
		}
	}
}

// auditLaneRecord tallies one record, and hands a master record to number when it is set. A record
// without a 32-byte txid bin is not a transaction record; one holding none of laneAuditBins never
// reaches it, since the scan names its bins. A master record is the one whose key is its txid; any
// other with a txid is a page, which numbering leaves to its master.
func auditLaneRecord(r *laneAuditReader, rec *aerospike.Record, tally *audit.Tally, chain *audit.Chain, number *backfill.IndexWriter) error {
	bins := rec.Bins
	namespace, set := r.namespace, r.set

	txid, ok := bins[fields.TxID.String()].([]byte)
	if !ok || len(txid) != 32 {
		tally.Inc(audit.Unrecognised, 1)
		return nil
	}

	masterKey, err := aerospike.NewKey(namespace, set, txid)
	if err != nil {
		return err
	}

	auditSlots(bins, tally)

	own := binLanePosition(bins[fields.LanePosition.String()])

	if !bytes.Equal(masterKey.Digest(), rec.Key.Digest()) {
		switch {
		case own == lane.None:
			tally.Inc(audit.PageWithoutOwn, 1)
		case lane.Valid(own):
			tally.Inc(audit.PageWithOwn, 1)
			return r.comparePageWithMaster(masterKey, own, tally)
		default:
			tally.Inc(audit.PageInvalidOwn, 1)
		}

		return nil
	}

	coinbase, _ := bins[fields.IsCoinbase.String()].(bool)

	if owed, ok := bins[fields.SlotMovesOwed.String()].([]interface{}); ok {
		tally.Inc(audit.OwedMoves, int64(len(owed)))
	}

	parents, entries := parentCopy(coinbase, bins[fields.ParentLanePositions.String()])

	if parents == audit.ParentsPresent {
		parents = tally.ParentCopyCount(entries)
	}

	if parents == audit.ParentsPresent {
		hashes, counted, err := r.recordParents(txid, bins)
		if err != nil {
			return err
		}

		if parents = audit.ParentCopy(len(entries), len(hashes), counted); parents == audit.ParentsPresent && r.samples.Take() {
			sample, err := audit.JudgeParentSample(entries, func(i int) ([]uint64, error) { return r.ownPosition(hashes[i]) })
			if err != nil {
				return err
			}

			tally.Inc(sample, 1)
		}
	}

	tally.Add(audit.Record{
		Kind:     "aerospike master record",
		Coinbase: coinbase,
		Own:      own,
		BlockIDs: binBlockIDs(bins[fields.BlockIDs.String()]),
		Parents:  parents,
	})

	if number == nil {
		return nil
	}

	copies, ok := numberingCopies(coinbase, own, bins)
	if !ok {
		tally.Inc(audit.NumberBinsUnreadable, 1)
		return nil
	}

	outcome, recordErr := number.Record(chainhash.Hash(txid), copies, chain)
	if recordErr != nil {
		return recordErr
	}

	tally.CountNumbering(outcome)

	return nil
}

// numberingCopies is a master record as numbering reads it: the record itself, unmined, or once
// for each block its block, height and subtree-index bins name, which line up entry for entry. It
// returns false when they do not.
func numberingCopies(coinbase bool, own uint64, bins aerospike.BinMap) ([]backfill.Copy, bool) {
	ids, idsOK := binUint32s(bins[fields.BlockIDs.String()])
	heights, heightsOK := binUint32s(bins[fields.BlockHeights.String()])
	subtrees, subtreesOK := binUint32s(bins[fields.SubtreeIdxs.String()])

	if !idsOK || !heightsOK || !subtreesOK || len(heights) != len(ids) || len(subtrees) != len(ids) {
		return nil, false
	}

	record := backfill.Copy{Identity: true, Coinbase: coinbase, Own: own}

	if len(ids) == 0 {
		return []backfill.Copy{record}, true
	}

	copies := make([]backfill.Copy, len(ids))

	for i, id := range ids {
		copies[i] = record
		copies[i].Mined, copies[i].BlockID, copies[i].Height, copies[i].Subtree = true, id, heights[i], subtrees[i]
	}

	return copies, true
}

// binUint32s reads a list bin of non-negative integers that fit 32 bits; an absent bin is empty.
func binUint32s(v interface{}) ([]uint32, bool) {
	if v == nil {
		return nil, true
	}

	list, ok := v.([]interface{})
	if !ok {
		return nil, false
	}

	out := make([]uint32, len(list))

	for i, e := range list {
		var n int64

		switch t := e.(type) {
		case int:
			n = int64(t)
		case int64:
			n = t
		default:
			return nil, false
		}

		if n < 0 || n > math.MaxUint32 {
			return nil, false
		}

		out[i] = uint32(n)
	}

	return out, true
}

// comparePageWithMaster reads the own position of a page's master record, which may sit in a
// partition the run does not scan, and counts a page whose position the master does not hold.
func (r *laneAuditReader) comparePageWithMaster(masterKey *aerospike.Key, own uint64, tally *audit.Tally) error {
	master, err := r.ownPositionAt(masterKey)
	if err != nil {
		return err
	}

	switch {
	case master == nil:
		tally.Inc(audit.PageNoMaster, 1)
	case master[0] != own:
		tally.Inc(audit.PageOwnWrong, 1)
	}

	return nil
}

// ownPosition reads the own position of the master record of txid: none when there is no record
// or the record holds no position, so neither judges a parent copy.
func (r *laneAuditReader) ownPosition(txid chainhash.Hash) ([]uint64, error) {
	key, keyErr := aerospike.NewKey(r.namespace, r.set, txid[:])
	if keyErr != nil {
		return nil, keyErr
	}

	held, err := r.ownPositionAt(key)
	if err != nil || len(held) == 0 || held[0] == lane.None {
		return nil, err
	}

	return held, nil
}

// ownPositionAt reads the own position bin of the record at key: nil when there is no record, and
// lane.None when the record holds no position. The client takes no context, so it is checked here.
func (r *laneAuditReader) ownPositionAt(key *aerospike.Key) ([]uint64, error) {
	if err := r.ctx.Err(); err != nil {
		return nil, err
	}

	rec, aErr := r.client.Get(aerospike.NewPolicy(), key, fields.LanePosition.String())
	if aErr != nil {
		if aErr.Matches(types.KEY_NOT_FOUND_ERROR) {
			return nil, nil
		}

		return nil, errors.NewStorageError("could not read the record of a parent or a page's master", aErr)
	}

	return []uint64{binLanePosition(rec.Bins[fields.LanePosition.String()])}, nil
}

// recordParents returns a master record's distinct parents in the order its parent copy lists
// them. counted is false when the store keeps nothing to count them by: a record with no inputs
// bin (one stored without its body), or an external one with no input references and no full
// stored copy (gone, or trimmed to its outputs with more inputs than it keeps references for).
func (r *laneAuditReader) recordParents(txid []byte, bins aerospike.BinMap) (parents []chainhash.Hash, counted bool, err error) {
	var inpoints subtree.TxInpoints

	external, _ := bins[fields.External.String()].(bool)

	switch {
	case external && bins[fields.Inputs.String()] != nil:
		inpoints, err = trimmedTxInpoints(bins)
	case external:
		if r.external == nil {
			return nil, false, errors.NewConfigurationError("transaction %x is stored externally, and the audit has no external store to read it from", txid)
		}

		reader, readErr := r.external.GetIoReader(r.ctx, txid, fileformat.FileTypeTx)
		if errors.Is(readErr, errors.ErrNotFound) {
			return nil, false, nil
		}

		if readErr != nil {
			return nil, false, errors.NewStorageError("could not read external transaction %x", txid, readErr)
		}

		inputs, parseErr := txparse.ParseInputReferencesFromExtendedTx(reader)
		_ = reader.Close()

		if parseErr != nil {
			return nil, false, errors.NewStorageError("could not read the inputs of external transaction %x", txid, parseErr)
		}

		inpoints, err = subtree.NewTxInpointsFromInputs(inputs)
	default:
		list, ok := bins[fields.Inputs.String()].([]interface{})
		if !ok {
			return nil, false, nil
		}

		inputs := make([]*bt.Input, len(list))

		for i, e := range list {
			b, ok := e.([]byte)
			if !ok {
				return nil, false, errors.NewStorageError("input %d of transaction %x is not bytes", i, txid)
			}

			inputs[i] = &bt.Input{}
			if _, err = inputs[i].ReadFromExtended(bytes.NewReader(b)); err != nil {
				return nil, false, errors.NewStorageError("could not read input %d of transaction %x", i, txid, err)
			}
		}

		inpoints, err = subtree.NewTxInpointsFromInputs(inputs)
	}

	if err != nil {
		return nil, false, errors.NewStorageError("could not count the parents of transaction %x", txid, err)
	}

	return inpoints.GetParentTxHashes(), true, nil
}

// binLanePosition reads an own position bin: None when absent, UnreadablePosition when it is not
// an integer.
func binLanePosition(v interface{}) uint64 {
	switch t := v.(type) {
	case nil:
		return lane.None
	case int:
		return lane.FromSigned(int64(t))
	case int64:
		return lane.FromSigned(t)
	default:
		return audit.UnreadablePosition
	}
}

func binBlockIDs(v interface{}) []uint32 {
	list, _ := v.([]interface{})
	ids := make([]uint32, 0, len(list))

	for _, e := range list {
		switch t := e.(type) {
		case int:
			ids = append(ids, uint32(t)) //nolint:gosec // block IDs are stored from uint32
		case int64:
			ids = append(ids, uint32(t)) //nolint:gosec // block IDs are stored from uint32
		}
	}

	return ids
}

// parentCopy judges a master's parent copy by itself and returns its entries when every one is a
// valid position. Its length is checked against the record's parents afterwards.
func parentCopy(coinbase bool, v interface{}) (audit.Count, []uint64) {
	if coinbase {
		return audit.ParentsNotApplicable, nil
	}

	if v == nil {
		return audit.ParentsMissing, nil
	}

	list, ok := v.([]interface{})
	if !ok || len(list) == 0 {
		return audit.ParentsMalformed, nil
	}

	entries := make([]uint64, len(list))

	for i, e := range list {
		p, err := laneListElement(e, fields.ParentLanePositions, i)
		if err != nil || !lane.Valid(p) {
			return audit.ParentsMalformed, nil
		}

		entries[i] = p
	}

	return audit.ParentsPresent, entries
}

// auditSlots counts what the slot of each spent output in the record holds. A slot bin that is not
// a whole number of positions, or covers more outputs than the record holds, is counted once as
// unreadable.
func auditSlots(bins aerospike.BinMap, tally *audit.Tally) {
	utxos, _ := bins[fields.Utxos.String()].([]interface{})

	var slots []byte

	if v, found := bins[fields.SpendingLanePositions.String()]; found && v != nil {
		b, ok := v.([]byte)
		if !ok || len(b)%lane.PositionSize != 0 || len(b)/lane.PositionSize > len(utxos) {
			tally.Inc(audit.SlotUnreadable, 1)
			return
		}

		slots = b
	}

	for i, e := range utxos {
		b, ok := e.([]byte)
		if !ok || len(b) != spentUtxoSize {
			continue
		}

		if bytes.Count(b[32:], []byte{frozenByte}) == spentUtxoSize-32 {
			tally.Inc(audit.SlotFrozen, 1)
			continue
		}

		var v uint64
		if (i+1)*lane.PositionSize <= len(slots) {
			v = binary.LittleEndian.Uint64(slots[i*lane.PositionSize:])
		}

		switch {
		case v == lane.None:
			tally.Inc(audit.SlotEmpty, 1)
		case v == lane.CheckpointSpender:
			tally.Inc(audit.SlotCheckpoint, 1)
		case v == conversionSlotMarker:
			tally.Inc(audit.SlotConversionMarker, 1)
		case lane.Valid(v):
			tally.Inc(tally.SpenderCount(v), 1)
		default:
			tally.Inc(audit.SlotInvalid, 1)
		}
	}
}
