package subtreeprocessor

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"slices"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
)

// preparedTxMap is the transaction map of a block built while the block is being validated.
// The map only depends on the block's subtree list, so it can be built before the block is
// added, and moveForwardBlock does not have to read the block's subtrees afterwards.
type preparedTxMap struct {
	hash     chainhash.Hash
	subtrees []chainhash.Hash
	cancel   context.CancelFunc
	// done is closed when txCount, txMap, conflicting and err are set
	done        chan struct{}
	txCount     uint64
	txMap       *SortedHashSet
	conflicting []chainhash.Hash
	err         error
}

// failed reports whether the prepare has ended with an error.
func (p *preparedTxMap) failed() bool {
	select {
	case <-p.done:
		return p.err != nil
	default:
		return false
	}
}

// PrepareBlock starts building the transaction map of a block on the current tip that is
// still being validated. The block comes from a peer and is not trusted: its subtree list is
// first bound to the header's merkle root, and the map is sized from the bound body, never
// from the claimed transaction count. moveForwardBlock only takes the map for a block with
// the same hash and subtree list, once that block has been validated and added. A block that
// has no subtrees is ignored. A block that is not on the current tip goes to prepareForkBlock
// when the reorg fast path is on, which prepares a set for a fork reorg and ignores a block that
// is not a competitor of the tip or a child of one; with the fast path off it is ignored. One
// block is prepared at a time; a new one replaces it. A prepare that failed is replaced by the
// next hint for the block, so block validation's retry gets another attempt.
//
// The same block hash with another subtree list does not replace a prepare until its list is
// bound to the header: a peer can relay the honest header with a list of its own valid
// subtrees, and that must not cancel the honest prepare.
//
// A map that is not taken is dropped as soon as the tip is seen to have moved past its block,
// when it is built, or by the next PrepareBlock or moveForwardBlock. A block that fails
// validation, so never moves the tip, holds its map until then, which is at most one block
// interval.
func (stp *SubtreeProcessor) PrepareBlock(block *model.Block) {
	if block == nil || len(block.Subtrees) == 0 {
		return
	}

	if stp.tipMovedPast(block) {
		// a competitor of the tip, or a child of one, is for the fork reorg
		if stp.settings.BlockAssembly.ReorgFastPath {
			stp.prepareForkBlock(block)
		}

		return
	}

	hash := *block.Hash()

	subtrees := make([]chainhash.Hash, len(block.Subtrees))
	for i, subtree := range block.Subtrees {
		subtrees[i] = *subtree
	}

	// install is false when the prepare must bind its list before it replaces the current one
	install := true

	stp.preparedMu.Lock()
	if stp.tipMovedPast(block) || stp.preparedBlocked(block) {
		stp.preparedMu.Unlock()
		return
	}

	if existing := stp.prepared; existing != nil {
		switch {
		case !existing.hash.IsEqual(&hash):
			stp.retirePreparedLocked(existing)
		case existing.failed():
			stp.retirePreparedLocked(existing)
		case sameSubtrees(existing.subtrees, block.Subtrees):
			stp.preparedMu.Unlock()
			return
		default:
			install = false
		}
	}

	ctx, cancel := context.WithCancel(context.Background())

	p := &preparedTxMap{
		hash:     hash,
		subtrees: subtrees,
		cancel:   cancel,
		done:     make(chan struct{}),
	}

	if install {
		stp.prepared = p
	}

	stp.preparedMu.Unlock()

	go stp.runPrepare(ctx, p, block, install)
}

// runPrepare binds the block, builds its transaction map, and sets the result on p.
func (stp *SubtreeProcessor) runPrepare(ctx context.Context, p *preparedTxMap, block *model.Block, installed bool) {
	defer func() {
		close(p.done)
		stp.preparedMu.Lock()
		for i, retired := range stp.retiredPrepared {
			if retired == p {
				stp.retiredPrepared = append(stp.retiredPrepared[:i:i], stp.retiredPrepared[i+1:]...)
				break
			}
		}
		stp.preparedMu.Unlock()
	}()

	p.txCount, _, p.err = stp.bindPreparedBlock(ctx, block, false)
	if p.err != nil {
		stp.logger.Warnf("[PrepareBlock][%s] not preparing the block: %v", block.String(), p.err)
		return
	}

	if !installed && !stp.installPrepared(p, block) {
		p.cancel()
		p.err = errors.NewProcessingError("prepared block is not the one being prepared")

		return
	}

	if stp.dropIfTipMovedPast(p, block) {
		return
	}

	blockSubtreesMap := make(map[chainhash.Hash]int, len(p.subtrees))
	for idx, subtree := range p.subtrees {
		blockSubtreesMap[subtree] = idx
	}

	stp.logger.Infof("[PrepareBlock][%s] building transaction map of %d subtrees before the block is added", block.String(), len(p.subtrees))

	p.txMap, p.conflicting, p.err = stp.CreateTransactionMap(ctx, blockSubtreesMap, len(p.subtrees), p.txCount)
	if p.err != nil {
		stp.logger.Warnf("[PrepareBlock][%s] building transaction map failed, it is built when the block is added: %v", block.String(), p.err)
		return
	}

	if stp.dropIfTipMovedPast(p, block) {
		return
	}

	stp.logger.Infof("[PrepareBlock][%s] building transaction map DONE", block.String())
}

// installPrepared makes p, whose list is bound to its header, the prepared block, replacing
// a prepare for the same block hash. It does not replace one for another block, or one with
// the same list that is already installed.
func (stp *SubtreeProcessor) installPrepared(p *preparedTxMap, block *model.Block) bool {
	stp.preparedMu.Lock()
	defer stp.preparedMu.Unlock()
	if stp.tipMovedPast(block) || stp.preparedBlocked(block) {
		return false
	}

	if existing := stp.prepared; existing != nil {
		if !existing.hash.IsEqual(&p.hash) || slices.Equal(existing.subtrees, p.subtrees) {
			return false
		}

		stp.retirePreparedLocked(existing)
	}

	stp.prepared = p

	return true
}

// tipMovedPast reports whether block is no longer on top of the current tip.
func (stp *SubtreeProcessor) tipMovedPast(block *model.Block) bool {
	currentBlockHeader := stp.currentBlockHeader.Load()

	return currentBlockHeader == nil || !block.Header.HashPrevBlock.IsEqual(currentBlockHeader.Hash())
}

// preparedBlocked is called with preparedMu held.
func (stp *SubtreeProcessor) preparedBlocked(block *model.Block) bool {
	return stp.blockPrepared && block.Header.HashPrevBlock.IsEqual(&stp.blockedPreparedTip)
}

// retirePreparedLocked cancels p and keeps a builder that has not finished reachable until
// its done channel closes. preparedMu is held.
func (stp *SubtreeProcessor) retirePreparedLocked(p *preparedTxMap) {
	p.cancel()
	select {
	case <-p.done:
	default:
		stp.retiredPrepared = append(stp.retiredPrepared, p)
	}
}

// retirePreparedForReorg detaches the old tip's child map before a fast apply. A cancelled
// builder must finish before the copy starts; otherwise the fast path declines.
func (stp *SubtreeProcessor) retirePreparedForReorg(ctx context.Context, tip *chainhash.Hash) bool {
	stp.preparedMu.Lock()
	stp.blockedPreparedTip = *tip
	stp.blockPrepared = true
	p := stp.prepared
	stp.prepared = nil
	if p != nil {
		stp.retirePreparedLocked(p)
	}
	pending := slices.Clone(stp.retiredPrepared)
	stp.preparedMu.Unlock()

	if len(pending) == 0 {
		return true
	}

	waitCtx, cancel := context.WithTimeout(ctx, retiredBuildWait)
	defer cancel()
	for _, retired := range pending {
		select {
		case <-retired.done:
		case <-waitCtx.Done():
			return false
		}
	}
	return true
}

func (stp *SubtreeProcessor) finishPreparedReorg() {
	stp.preparedMu.Lock()
	stp.blockPrepared = false
	stp.preparedMu.Unlock()
}

// dropIfTipMovedPast drops p and its map when the tip has moved past its block: a hint that
// arrived after the block was added, or a map finished after another block took its place.
// Nothing takes such a map, and it can be several GB.
func (stp *SubtreeProcessor) dropIfTipMovedPast(p *preparedTxMap, block *model.Block) bool {
	stp.preparedMu.Lock()
	if !stp.tipMovedPast(block) && !stp.preparedBlocked(block) {
		stp.preparedMu.Unlock()
		return false
	}
	if stp.prepared == p {
		stp.prepared = nil
	}
	stp.preparedMu.Unlock()

	p.cancel()

	p.txMap = nil
	p.conflicting = nil
	p.err = errors.NewProcessingError("tip moved past the prepared block")

	return true
}

// bindPreparedBlock binds the block's subtree list to its header, as block validation does
// before it loads the rest of a block: the first and last subtrees are read from the subtree
// store and bound to their keys (the first by the merkle check below, the last by hashing its
// nodes, serially so as not to exceed the preparation width), and the merkle root over the list, with the coinbase in the
// first subtree, must be the header's. It returns the tx count and first-subtree length;
// every subtree but the last is assumed to have that length. Fork preparation checks the
// middle lengths before sizing its set. Serial binding keeps fork preparation within its
// worker budget.
func (stp *SubtreeProcessor) bindPreparedBlock(ctx context.Context, block *model.Block, serial bool) (uint64, int, error) {
	if block.CoinbaseTx == nil {
		return 0, 0, errors.NewProcessingError("block has no coinbase tx")
	}

	last := len(block.Subtrees) - 1

	first, err := stp.readBoundSubtree(ctx, block.Subtrees[0])
	if err != nil {
		return 0, 0, err
	}

	lastSubtree := first
	if last > 0 {
		if lastSubtree, err = stp.readBoundSubtree(ctx, block.Subtrees[last]); err != nil {
			return 0, 0, err
		}

		// the header's merkle check composes the last subtree's cached root and never hashes its
		// nodes, and the length that sizes the map comes from them
		if err = model.ValidateSubtreeNodesMatchKeySerial(lastSubtree, block.Subtrees[last]); err != nil {
			return 0, 0, errors.NewProcessingError("subtree %s does not hash to its key", block.Subtrees[last].String(), err)
		}
	}

	if serial {
		err = block.CheckBodyBoundToHeaderSerial(first, lastSubtree)
	} else {
		err = block.CheckBodyBoundToHeader(first, lastSubtree)
	}
	if err != nil {
		return 0, 0, err
	}

	return uint64(last)*uint64(first.Length()) + uint64(lastSubtree.Length()), first.Length(), nil // nolint: gosec
}

// readBoundSubtree reads a subtree from the subtree store and checks that it is the one its
// key names.
func (stp *SubtreeProcessor) readBoundSubtree(ctx context.Context, hash *chainhash.Hash) (*subtreepkg.Subtree, error) {
	reader, err := stp.openSubtree(ctx, hash)
	if err != nil {
		return nil, err
	}

	defer func() {
		_ = reader.Close()
	}()

	subtree := &subtreepkg.Subtree{}
	if err = subtree.DeserializeFromReader(reader); err != nil {
		return nil, errors.NewProcessingError("error deserializing subtree %s", hash.String(), err)
	}

	if root := subtree.RootHash(); root == nil || !root.IsEqual(hash) {
		return nil, errors.NewProcessingError("subtree %s does not hash to its key", hash.String())
	}

	return subtree, nil
}

// openSubtree opens a subtree file, a checked one or one still to be checked.
func (stp *SubtreeProcessor) openSubtree(ctx context.Context, hash *chainhash.Hash) (io.ReadCloser, error) {
	reader, err := stp.subtreeStore.GetIoReader(ctx, hash[:], fileformat.FileTypeSubtree)
	if err != nil {
		if reader, err = stp.subtreeStore.GetIoReader(ctx, hash[:], fileformat.FileTypeSubtreeToCheck); err != nil {
			return nil, errors.NewServiceError("error getting subtree %s", hash.String(), err)
		}
	}

	return reader, nil
}

// readSubtreeLength reads the leaf count a subtree file's header claims, and checks that the header's root
// is the key. It reads no node: whatever reads the nodes next fails on a count the file does not hold.
func (stp *SubtreeProcessor) readSubtreeLength(ctx context.Context, hash *chainhash.Hash) (uint64, error) {
	reader, err := stp.openSubtree(ctx, hash)
	if err != nil {
		return 0, err
	}

	defer func() {
		_ = reader.Close()
	}()

	var header [subtreeHeaderLen]byte
	if _, err = io.ReadFull(reader, header[:]); err != nil {
		return 0, errors.NewProcessingError("error reading the header of subtree %s", hash.String(), err)
	}

	if !bytes.Equal(header[:32], hash[:]) {
		return 0, errors.NewProcessingError("subtree %s does not hash to its key", hash.String())
	}

	return binary.LittleEndian.Uint64(header[subtreeHeaderLen-8:]), nil
}

// takePreparedTxMap returns the map prepared for block, waiting for it if it is still being
// built. It only returns one built for the same block hash and subtree list, over exactly the
// subtrees moveForwardBlock maps (numSubtreesToMap of them, none of them this node's own).
// Any prepared map is dropped.
func (stp *SubtreeProcessor) takePreparedTxMap(ctx context.Context, block *model.Block, numSubtreesToMap int) (*SortedHashSet, []chainhash.Hash, bool) {
	// a block added on top of the tip moves the tip past the competitors the fork sets were for
	stp.releaseForkPrepared()

	stp.preparedMu.Lock()
	p := stp.prepared
	stp.prepared = nil
	stp.preparedMu.Unlock()

	if p == nil {
		return nil, nil, false
	}

	if !p.hash.IsEqual(block.Hash()) || !sameSubtrees(p.subtrees, block.Subtrees) || numSubtreesToMap != len(block.Subtrees) {
		stp.preparedMu.Lock()
		stp.retirePreparedLocked(p)
		stp.preparedMu.Unlock()
		return nil, nil, false
	}

	select {
	case <-p.done:
	case <-ctx.Done():
		stp.preparedMu.Lock()
		stp.retirePreparedLocked(p)
		stp.preparedMu.Unlock()
		return nil, nil, false
	}

	p.cancel()

	if p.err != nil {
		return nil, nil, false
	}

	return p.txMap, p.conflicting, true
}

func sameSubtrees(prepared []chainhash.Hash, subtrees []*chainhash.Hash) bool {
	if len(prepared) != len(subtrees) {
		return false
	}

	for i := range prepared {
		if subtrees[i] == nil || !prepared[i].IsEqual(subtrees[i]) {
			return false
		}
	}

	return true
}
