package blockvalidation

import (
	"context"
	"encoding/binary"
	"io"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// The lanes sample check, at utxostore_laneMigration lanes. There the mined write has stopped, so the
// full membership check, which compares the positions that write returns with the rows
// (checkLaneMembership), has nothing to compare. Instead, once a block is marked mined, a background
// worker reads up to laneSampleSize of its members by transaction ID and checks that the block's
// stored rows cover each member's own lane position. A member they do not cover is an under-claim,
// counted and logged as the full check logs one, with route sample. Nothing repairs it, rewrites a row
// or marks the block invalid (design D-17).
//
// The sample cannot see an over-claim, a row position no member holds: it reads only the members it
// picked, so every other row position would look like one. A sample that finds nothing is therefore
// not an all-clear, and nothing here reports one.
//
// It is off the block's path: the setMined worker and quick validation's commit only queue the block
// (queueLaneSample), a full queue drops it, and one worker samples one block at a time, each within
// laneSampleTimeout. A restart loses the queued blocks; nothing samples them again.

// laneSampleSize is the most members one block's sample reads.
const laneSampleSize = 1000

// laneSampleQueueSize is how many blocks wait for the sample worker before more are dropped.
const laneSampleQueueSize = 64

// laneSampleTimeout bounds one block's sample, from its header read to its last store read. The
// worker reads it once, when it starts. A var so a test can shorten it.
var laneSampleTimeout = 2 * time.Minute

// A subtree file holds its root hash, fees, size and node count, then 48 bytes per node: the
// transaction ID, its fee and its size (go-subtree Serialize).
const (
	subtreeFileHeaderBytes = 32 + 8 + 8 + 8
	subtreeFileNodeBytes   = 32 + 8 + 8
)

// laneSampler is the sample worker's queue and the bound on each sample.
type laneSampler struct {
	queue   chan chainhash.Hash
	timeout time.Duration
}

// laneSampleResult is one block's sample: its state (lane.SampleRun and the others), how many
// members it picked and what each read gave, and the mismatches it found.
type laneSampleResult struct {
	state      string
	picked     uint64
	checked    uint64
	unreadable uint64
	noRecord   uint64
	noPosition uint64
	mismatches []membershipMismatch
}

// startLaneSampler starts the sample worker at lanes, until ctx ends. At off and shadow it starts
// nothing, and queueLaneSample does nothing.
func (u *BlockValidation) startLaneSampler(ctx context.Context) {
	if u.settings == nil || u.settings.UtxoStore.LaneMigration != settings.LaneMigrationLanes || u.laneSampler != nil {
		return
	}

	s := &laneSampler{queue: make(chan chainhash.Hash, laneSampleQueueSize), timeout: laneSampleTimeout}
	u.laneSampler = s

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case hash := <-s.queue:
				u.sampleLaneBlock(ctx, hash, s.timeout)
			}
		}
	}()
}

// queueLaneSample queues blockHash, just marked mined, for its sample. It never waits: with the queue
// full the block is dropped and counted.
func (u *BlockValidation) queueLaneSample(blockHash *chainhash.Hash) {
	s := u.laneSampler
	if s == nil || blockHash == nil {
		return
	}

	select {
	case s.queue <- *blockHash:
	default:
		lane.CountMembershipSample(lane.SampleDropped)
	}
}

// setMinedAndSample is one setMined worker run for blockHash: the mined step, the heal's retry when
// it failed, and, once a valid block's run succeeded, its sample queued. The sample checks the block
// is marked mined before it reads anything, since a run also succeeds when it leaves the block to
// another.
func (u *BlockValidation) setMinedAndSample(ctx context.Context, blockHash *chainhash.Hash, invalid bool) error {
	err := u.setTxMinedStatus(ctx, blockHash, invalid)
	if err != nil && !invalid {
		err = u.retrySetMinedAfterHeal(ctx, blockHash, err)
	}

	if err == nil && !invalid {
		u.queueLaneSample(blockHash)
	}

	return err
}

// sampleLaneBlock runs the sample of blockHash within timeout, counts its result and returns it.
func (u *BlockValidation) sampleLaneBlock(ctx context.Context, blockHash chainhash.Hash, timeout time.Duration) laneSampleResult {
	res := u.boundedLaneSample(ctx, blockHash, timeout)

	lane.CountMembershipSample(res.state)
	lane.CountMembershipSampledMembers(lane.SampledChecked, res.checked)
	lane.CountMembershipSampledMembers(lane.SampledUnreadable, res.unreadable)
	lane.CountMembershipSampledMembers(lane.MembershipNoRecord, res.noRecord)
	lane.CountMembershipSampledMembers(lane.MembershipNoPosition, res.noPosition)

	if u.laneSampleChecked != nil {
		u.laneSampleChecked(blockHash, res)
	}

	return res
}

// boundedLaneSample is runLaneSample within timeout, run on a goroutine that holds the one
// sample slot until it returns. A sample past the bound is counted incomplete and left running, since
// the Aerospike client does not follow its context; the next sample waits for the slot within its own
// bound, so reads that never answer keep one sample waiting, never one per block. A panic in the
// sample is recovered on that goroutine and counted incomplete. Only a result that arrives within the
// bound has its mismatches logged and counted, here on the worker.
func (u *BlockValidation) boundedLaneSample(ctx context.Context, blockHash chainhash.Hash, timeout time.Duration) laneSampleResult {
	sampleCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	u.laneSampleSlotOnce.Do(func() { u.laneSampleSlot = make(chan struct{}, 1) })

	select {
	case u.laneSampleSlot <- struct{}{}:
	case <-sampleCtx.Done():
		u.logger.Warnf("[laneSample][%s] not sampled: an earlier sample still runs after %s", blockHash.String(), timeout)

		return laneSampleResult{state: lane.SampleIncomplete}
	}

	type finished struct {
		res    laneSampleResult
		report func()
	}

	done := make(chan finished, 1)

	go func() {
		defer func() { <-u.laneSampleSlot }()

		defer func() {
			if r := recover(); r != nil {
				u.logger.Errorf("[laneSample][%s] the sample panicked: %v", blockHash.String(), r)
				done <- finished{res: laneSampleResult{state: lane.SampleIncomplete}}
			}
		}()

		res, report := u.runLaneSample(sampleCtx, blockHash)
		done <- finished{res: res, report: report}
	}()

	select {
	case f := <-done:
		if f.report != nil {
			f.report()
		}

		return f.res
	case <-sampleCtx.Done():
		u.logger.Warnf("[laneSample][%s] not sampled: no result within %s", blockHash.String(), timeout)

		return laneSampleResult{state: lane.SampleIncomplete}
	}
}

// runLaneSample reads and compares blockHash's sample. It returns the result and, for a sample that
// ran, report, which logs and counts its mismatches and unread members.
func (u *BlockValidation) runLaneSample(ctx context.Context, blockHash chainhash.Hash) (laneSampleResult, func()) {
	incomplete := func(what string, err error) (laneSampleResult, func()) {
		u.logger.Warnf("[laneSample][%s] not sampled: %s: %v", blockHash.String(), what, err)

		return laneSampleResult{state: lane.SampleIncomplete}, nil
	}

	_, meta, err := u.blockchainClient.GetBlockHeader(ctx, &blockHash)
	if err == nil && meta == nil {
		err = errors.NewProcessingError("no block header meta")
	}

	if err != nil {
		return incomplete("reading the block header", err)
	}

	if meta.Invalid || !meta.MinedSet {
		return laneSampleResult{state: lane.SampleSkipped}, nil
	}

	block, err := u.blockchainClient.GetBlock(ctx, &blockHash)
	if err != nil {
		return incomplete("reading the block", err)
	}

	picked, err := u.laneSampleMembers(ctx, block)
	if err != nil {
		return incomplete("reading its subtree files", err)
	}

	rows, err := u.blockchainClient.LaneMapRows(ctx, meta.ID)
	if err != nil {
		return incomplete("reading its lane map rows", err)
	}

	res := laneSampleResult{state: lane.SampleRun, picked: uint64(len(picked))}
	answers := u.readLaneSample(ctx, picked, &res)

	taken, err := sampledPositionsTaken(rows, answers)
	if err != nil {
		return incomplete("reading its lane map rows", err)
	}

	cmp := compareLaneMembership(meta.ID, false, res.picked, taken, answers, true)
	res.mismatches = cmp.mismatches

	return res, func() {
		for _, m := range res.mismatches {
			u.logMembershipMismatch(block, meta.ID, m)
		}

		if res.unreadable > 0 {
			u.logger.Warnf("[laneSample][%s] %d of %d sampled members could not be read, so they were not checked against the rows", blockHash.String(), res.unreadable, res.picked)
		}
	}
}

// laneSampleMembers picks the members block's sample reads, laneSamplePicks's from each subtree, and
// reads their transaction IDs from the subtree files.
func (u *BlockValidation) laneSampleMembers(ctx context.Context, block *model.Block) ([]chainhash.Hash, error) {
	if block.TransactionCount <= 1 || len(block.Subtrees) == 0 {
		return nil, nil
	}

	total := block.TransactionCount - 1
	phase := binary.LittleEndian.Uint64(block.Hash()[:8])
	picked := make([]chainhash.Hash, 0, min(total, laneSampleSize))

	var before uint64

	for i, hash := range block.Subtrees {
		if before >= total {
			break
		}

		hashes, members, err := u.readLaneSampleSubtree(ctx, hash, func(n uint64) []uint64 {
			return laneSamplePicks(phase, i, len(block.Subtrees), before, n, total)
		})
		if err != nil {
			return nil, errors.NewStorageError("subtree %d (%s)", i, hash.String(), err)
		}

		if i == 0 && members > 0 {
			members--
		}

		picked = append(picked, hashes...)
		before += members
	}

	return picked, nil
}

// laneSamplePicks is the node indexes the sample reads from subtree i of a block of subtrees
// subtrees. Subtree i holds n nodes, with before members in the subtrees ahead of it, and the block
// holds total members, the coinbase left out. Its sample is min(total, laneSampleSize) members, so a
// block of no more members than that is read whole. A block of no more subtrees than that gives each
// subtree one pick and spreads the rest in proportion to each subtree's other members; a block of more
// subtrees spreads the whole sample in proportion to members. Within a subtree the picks are evenly
// spaced, from an offset set by phase, the block's hash, and the subtree's index.
//
// Why evenly across subtrees rather than at random: a block's rows are built from one lane bitmaps
// file per subtree, so a fault in one file hides only that subtree's members, and an even spread
// reaches every subtree where a random pick can miss one. The offset from the block's hash makes a
// rerun read the same members and moves the picks from block to block. Subtree 0's node 0 is never
// picked: the file holds a placeholder there, not the coinbase's transaction ID.
func laneSamplePicks(phase uint64, i, subtrees int, before, n, total uint64) []uint64 {
	var first uint64
	if i == 0 && n > 0 {
		first = 1
	}

	if before >= total || n <= first {
		return nil
	}

	members := min(n-first, total-before)
	size := min(total, laneSampleSize)

	var q uint64

	if k := uint64(subtrees); k <= size {
		// One pick each, then the extra picks over the members past each subtree's first. Each
		// subtree ahead holds at least one member, so before-i of them are past a first.
		extra, rest := size-k, total-k
		q = 1

		if rest > 0 && before >= uint64(i) {
			past := before - uint64(i)
			q += extra*(past+members-1)/rest - extra*past/rest
		}
	} else {
		q = size*(before+members)/total - size*before/total
	}

	q = min(q, members)
	if q == 0 {
		return nil
	}

	// q is at most members, so the stride is at least 1, and the picks, each at least a stride past
	// the last, stay distinct and below n.
	stride := members / q
	offset := (phase ^ (uint64(i) * 0x9e3779b97f4a7c15)) % stride

	out := make([]uint64, q)
	for j := range q {
		out[j] = first + offset + j*members/q
	}

	return out
}

// readLaneSampleSubtree opens the subtree file of hash, the validated one or else the one to check,
// reads its node count n, and reads the transaction IDs of the nodes pick(n) names, in rising order,
// skipping the rest. It returns them and n.
func (u *BlockValidation) readLaneSampleSubtree(ctx context.Context, hash *chainhash.Hash, pick func(n uint64) []uint64) ([]chainhash.Hash, uint64, error) {
	reader, err := u.subtreeStore.GetIoReader(ctx, hash[:], fileformat.FileTypeSubtree)
	if subtreeAbsent(err) {
		reader, err = u.subtreeStore.GetIoReader(ctx, hash[:], fileformat.FileTypeSubtreeToCheck)
	}

	if err != nil {
		return nil, 0, err
	}

	defer func() { _ = reader.Close() }()

	var header [subtreeFileHeaderBytes]byte
	if _, err = io.ReadFull(reader, header[:]); err != nil {
		return nil, 0, err
	}

	n := binary.LittleEndian.Uint64(header[subtreeFileHeaderBytes-8:])
	idxs := pick(n)
	out := make([]chainhash.Hash, 0, len(idxs))

	var (
		at   uint64
		node [subtreeFileNodeBytes]byte
	)

	for _, idx := range idxs {
		if err = skipBytes(reader, (idx-at)*subtreeFileNodeBytes); err != nil {
			return nil, 0, err
		}

		if _, err = io.ReadFull(reader, node[:]); err != nil {
			return nil, 0, err
		}

		out = append(out, chainhash.Hash(node[:chainhash.HashSize]))
		at = idx + 1
	}

	return out, n, nil
}

// skipBytes moves r on by n bytes: a seek where r can, as a file read from disk, otherwise a read.
func skipBytes(r io.Reader, n uint64) error {
	if n == 0 {
		return nil
	}

	if s, ok := r.(io.Seeker); ok {
		_, err := s.Seek(int64(n), io.SeekCurrent) //nolint:gosec // n is below a subtree file's size

		return err
	}

	_, err := io.CopyN(io.Discard, r, int64(n)) //nolint:gosec // n is below a subtree file's size

	return err
}

// readLaneSample reads the lane positions of picked, counts what each read gave into res, and returns
// the positions read by route, the one route lane.MembershipRouteSample. A record read with a valid
// position is checked; one with none, no record or a failed read is counted apart.
func (u *BlockValidation) readLaneSample(ctx context.Context, picked []chainhash.Hash, res *laneSampleResult) map[string]utxo.MinedLaneAnswers {
	if len(picked) == 0 {
		return nil
	}

	items := make([]*utxo.UnresolvedMetaData, len(picked))
	for i := range picked {
		items[i] = &utxo.UnresolvedMetaData{Hash: picked[i], Idx: i}
	}

	if err := u.utxoStore.BatchDecorate(ctx, items, fields.LanePosition); err != nil {
		u.logger.Warnf("[laneSample] reading the lane positions of %d sampled members: %v", len(items), err)
		res.unreadable += uint64(len(items))

		return nil
	}

	positions := utxo.NewMinedLanePositions()
	batch := positions.Batch(lane.MembershipRouteSample)

	for _, it := range items {
		switch {
		case it.Err == nil && it.Data != nil && lane.Valid(it.Data.LanePosition):
			batch.Position(it.Data.LanePosition)
			res.checked++
		case it.Err == nil && it.Data != nil && it.Data.LanePosition == lane.None:
			res.noPosition++
		case errors.Is(it.Err, errors.ErrTxNotFound):
			res.noRecord++
		default:
			res.unreadable++
		}
	}

	batch.Flush()

	return positions.Routes()
}

// sampledPositionsTaken is, per lane, the sampled positions in answers that rows, a block's stored
// rows, cover. Only rows whose range holds a sampled position have their hole data parsed.
func sampledPositionsTaken(rows []lane.MapRow, answers map[string]utxo.MinedLaneAnswers) (map[uint8]*roaring64.Bitmap, error) {
	taken := map[uint8]*roaring64.Bitmap{}
	holes := make(map[int]*roaring64.Bitmap, len(rows))

	for _, a := range answers {
		for l, bm := range a.Lanes {
			it := bm.Iterator()

			for it.HasNext() {
				p := it.Next()

				covered, err := rowsTake(rows, holes, l, p)
				if err != nil {
					return nil, err
				}

				if !covered {
					continue
				}

				if taken[l] == nil {
					taken[l] = roaring64.New()
				}

				taken[l].Add(p)
			}
		}
	}

	return taken, nil
}

// rowsTake reports whether a row of lane l takes position p, parsing a row's hole data into holes
// the first time it is needed.
func rowsTake(rows []lane.MapRow, holes map[int]*roaring64.Bitmap, l uint8, p uint64) (bool, error) {
	for i, r := range rows {
		if r.Lane != l || p < r.First || p > r.Last {
			continue
		}

		bm, parsed := holes[i]
		if !parsed {
			var err error

			if bm, err = r.Check(); err != nil {
				return false, err
			}

			holes[i] = bm
		}

		if ok, err := r.Taken(p, bm); err != nil || ok {
			return ok, err
		}
	}

	return false, nil
}
