package blockvalidation

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"math/big"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockchain/work"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/testutil/deletesafety"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// TestQueuedBlockKeepsItsSubtreeFiles pins that a node far behind keeps a queued block's subtree
// files until it validates that block, once the block's header chain carries real difficulty.
func TestQueuedBlockKeepsItsSubtreeFiles(t *testing.T) {
	const (
		// The incident: the node's tip was 396 when block 417's subtree arrived, so the subtree
		// was stamped 396 + 10, and the pruner deleted it at tip 416, 10 blocks later.
		tip          = uint32(396)
		retention    = uint32(10)
		safetyWindow = uint32(10)
		arrivalDAH   = tip + retention
		// Blocks 397 to 416 wait in the queue ahead of block 417, as they did on the lagging node.
		incidentAhead = 20
	)

	// Every subtree file written with a delete-at height, listed here so a type dropped from the
	// keep's own list leaves a file the keep misses.
	subtreeFileTypes := []fileformat.FileType{
		fileformat.FileTypeSubtree,
		fileformat.FileTypeSubtreeMeta,
		fileformat.FileTypeSubtreeToCheck,
		fileformat.FileTypeSubtreeData,
		fileformat.FileTypeSubtreeLaneBitmaps,
		fileformat.FileTypeSubtreeLanePositions,
		fileformat.FileTypeSubtreeConflicting,
	}

	for _, tt := range []struct {
		name string
		// ahead is how many blocks wait in the queue ahead of the block, incidentAhead when 0.
		ahead int
		// claimedHeight is the height in the fetched block's body, the peer's claim; nil claims the
		// true height.
		claimedHeight *uint32
		// parentUnchecked leaves the blocks ahead unchecked, so the block's parent is neither stored
		// nor checked. parentLate leaves only the parent unchecked when the block is queued; the
		// parent then passes its check ("checked") or is validated and stored ("validated").
		parentUnchecked bool
		parentLate      string
		// parentReadFails makes reading the parent's header fail with a storage error.
		parentReadFails bool
		// holdFull leaves no room in the hold, so a waiting block is dropped at once.
		holdFull bool
		// wrongBits gives the block difficulty bits other than the ones its height requires.
		wrongBits bool
		// futureTimestamp dates the block three hours ahead.
		futureTimestamp bool
		// headerMissesTarget serves a header whose hash misses its own target.
		headerMissesTarget bool
		// oldParent builds the block, with the difficulty its height requires, on the stored block
		// below the tip, so its chain has exactly the best block's work.
		oldParent bool
		// forgedList names a real subtree file that the header does not commit to.
		forgedList bool
		// storeFails fails every extension with a store error.
		storeFails bool
		// anotherKeepHolds has another queued block's keep hold the slot when this block is queued,
		// and anotherKeepEnds has it end shortly after.
		anotherKeepHolds bool
		// bindingSlotsTaken takes every binding slot before the block is queued.
		bindingSlotsTaken bool
		// subtreeArrivesDuringKeep stores the missing middle subtree's file while its first deletion
		// height is being extended, after it was found absent.
		subtreeArrivesDuringKeep bool
		// bindingPanics makes reading a subtree file for the binding panic.
		bindingPanics bool
		// intakeCancelled queues the block with a context already cancelled, as when the
		// announcement's request ends first.
		intakeCancelled bool
		anotherKeepEnds bool
		// announcedAgain has a second peer announce the queued block.
		announcedAgain bool
		// storeHoldsPastDeadline holds every extension until the keep's deadline, for a block with
		// more subtrees than the keep runs at once.
		storeHoldsPastDeadline bool
		// storePanics panics in every extension.
		storePanics bool
		// subtreeMissing lists a second subtree with none of its files in the store, and
		// subtreePartial one with only its subtree file, stored without a delete-at height.
		subtreeMissing bool
		subtreePartial bool
		// subtreeDataOnly lists a second subtree with only its data file, stored without a
		// delete-at height.
		subtreeDataOnly bool
		// setDAHAcceptsMisses wraps the store so SetDAH returns nil for a missing file, as the
		// memory and S3 stores do.
		setDAHAcceptsMisses bool
		// lastSubtreeMissing lists a last subtree whose file has not arrived, so the list cannot be
		// bound to the header.
		lastSubtreeMissing bool
		permanent          bool
		// kept expects the block's height plus retention; otherwise the arrival height stays.
		kept bool
	}{
		{name: "files stored before the block is queued", kept: true},
		{name: "a block 150 deep in the queue keeps its files until its own height", ahead: 150, kept: true},
		{name: "a parent neither stored nor checked keeps the arrival height", parentUnchecked: true},
		{name: "a parent whose read fails is not waited for", parentUnchecked: true, parentReadFails: true},
		{name: "a block waiting for its parent with the hold full is dropped and counted", parentUnchecked: true, holdFull: true},
		{name: "a block queued before its parent's check is kept once the parent passes", parentLate: "checked", kept: true},
		{name: "a block queued before its parent's check is kept once the parent is validated", parentLate: "validated", kept: true},
		{name: "a block whose parent is stored just after its check is kept", parentLate: "stored during the check", kept: true},
		{name: "difficulty bits other than the height requires keep the arrival height", wrongBits: true},
		{name: "a header three hours ahead keeps the arrival height", futureTimestamp: true},
		{name: "a header that misses its target keeps the arrival height", headerMissesTarget: true},
		{name: "a header with no more chain work than the best block keeps the arrival height", oldParent: true},
		{name: "a public header with a forged subtree list keeps the arrival height", forgedList: true},
		{name: "a forged subtree list is not held for its unknown parent", forgedList: true, parentUnchecked: true},
		{name: "a block whose binding finds no free slot keeps the arrival height", bindingSlotsTaken: true},
		{name: "a binding that panics frees its slot and counts as not bound", bindingPanics: true},
		{name: "a block queued by an announcement whose request has ended is kept", intakeCancelled: true, kept: true},
		{name: "a forged subtree list is refused without waiting for the keep slot", forgedList: true, anotherKeepHolds: true},
		{name: "a failed extension keeps the arrival height", storeFails: true},
		{name: "a claimed height of 0 is not trusted", claimedHeight: new(uint32(0)), kept: true},
		{name: "a claimed height below the true one is not trusted", claimedHeight: new(uint32(1)), kept: true},
		{name: "a claimed height far past the true one is not trusted", claimedHeight: new(uint32(1_000_000)), kept: true},
		{name: "a block queued while another keep runs waits for it", anotherKeepHolds: true, anotherKeepEnds: true, kept: true},
		{name: "a block whose wait for another keep runs out keeps the arrival height", anotherKeepHolds: true},
		{name: "a second announcement of a queued block starts no second keep", announcedAgain: true, kept: true},
		{name: "a keep stops at its deadline", storeHoldsPastDeadline: true},
		{name: "a panicking extension keeps the arrival height", storePanics: true},
		{name: "a subtree with no files in the store is counted absent", subtreeMissing: true, kept: true},
		{name: "a subtree with some of its files in the store is counted kept", subtreePartial: true, kept: true},
		{name: "a subtree with only its data file is counted absent", subtreeDataOnly: true, kept: true},
		{name: "a missing subtree is counted absent on a store whose SetDAH accepts misses", subtreeMissing: true, setDAHAcceptsMisses: true, kept: true},
		{name: "a subtree file arriving during the keep is counted absent", subtreeMissing: true, subtreeArrivesDuringKeep: true, kept: true},
		{name: "a block whose last subtree has not arrived keeps the arrival height", lastSubtreeMissing: true},
		{name: "a permanent file stays permanent", permanent: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			s, blockchainStore, block := newProcessBlockFoundHarness(ctx, t)
			s.settings.GlobalBlockHeightRetention = retention
			s.settings.SubtreeValidation.BlockHeightRetentionAdjustment = 0

			warnings := &warnCaptureLogger{Logger: s.logger}
			s.logger = warnings

			ahead := tt.ahead
			if ahead == 0 {
				ahead = incidentAhead
			}

			blockHeight := tip + uint32(ahead) + 1 //nolint:gosec // a small test count
			keptDAH := blockHeight + retention

			// The tip is stored; the blocks ahead and the block itself are headers mined on it with
			// the difficulty their heights require, which below the DAA fork is the parent's.
			start := uint32(time.Now().Add(-48 * time.Hour).Unix()) //nolint:gosec // a 2026 timestamp fits
			tipHeader := &model.BlockHeader{Version: 1, HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}, Timestamp: start, Bits: block.Header.Bits}
			oldHeader := &model.BlockHeader{Version: 2, HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}, Timestamp: start - 600, Bits: block.Header.Bits}

			// The tip carries 1,000 blocks' work and the old block one fewer.
			blockWork := work.CalcBlockWork(binary.LittleEndian.Uint32(block.Header.Bits.CloneBytes()))
			chainWork := func(blocks int64) []byte {
				return new(big.Int).Mul(blockWork, big.NewInt(blocks)).FillBytes(make([]byte, chainhash.HashSize))
			}

			trunk := headerTrunkClient{
				ClientI: s.blockchainClient,
				headers: map[chainhash.Hash]*model.BlockHeader{*tipHeader.Hash(): tipHeader, *oldHeader.Hash(): oldHeader},
				metas: map[chainhash.Hash]*model.BlockHeaderMeta{
					*tipHeader.Hash(): {Height: tip, ChainWork: chainWork(1000)},
					*oldHeader.Hash(): {Height: tip - 1, ChainWork: chainWork(999)},
				},
				best: *tipHeader.Hash(),
			}
			s.blockchainClient = trunk
			blockchainStore.BlockExists[*tipHeader.Hash()] = true
			blockchainStore.BlockExists[*oldHeader.Hash()] = true

			parent := tipHeader
			var aheadHeaders []*model.BlockHeader

			for range ahead {
				parent = mineQueuedHeader(parent, parent.Bits, parent.Timestamp+600)
				aheadHeaders = append(aheadHeaders, parent)
			}

			bits, timestamp := parent.Bits, parent.Timestamp+600
			if tt.wrongBits {
				other := uint32(0x207fffff)
				if binary.LittleEndian.Uint32(bits.CloneBytes()) == other {
					other = 0x2007ffff
				}

				binary.LittleEndian.PutUint32(bits[:], other)
			}

			if tt.futureTimestamp {
				timestamp = uint32(time.Now().Add(3 * time.Hour).Unix()) //nolint:gosec // a 2026 timestamp fits
			}

			if tt.oldParent {
				parent, timestamp = oldHeader, oldHeader.Timestamp+600
			}

			subtree, err := subtreepkg.NewTreeByLeafCount(2)
			require.NoError(t, err)
			require.NoError(t, subtree.AddCoinbaseNode())
			require.NoError(t, subtree.AddNode(chainhash.HashH([]byte("block 417 transaction")), 1, 100))
			subtreeHash := *subtree.RootHash()
			boundRoot, err := subtree.RootHashWithReplaceRootNode(block.CoinbaseTx.TxIDChainHash(), 0, uint64(block.CoinbaseTx.Size()))
			require.NoError(t, err)
			subtreeBytes, err := subtree.Serialize()
			require.NoError(t, err)

			subtreeHashes := []*chainhash.Hash{&subtreeHash}
			roots := []chainhash.Hash{*boundRoot}
			var middleHash chainhash.Hash
			var lastHash chainhash.Hash
			var lastBytes []byte
			if tt.subtreeMissing || tt.subtreePartial || tt.subtreeDataOnly {
				label := "a subtree not stored yet"
				if tt.subtreePartial {
					label = "a subtree with only its subtree file"
				}
				middleHash = chainhash.HashH([]byte(label))
				subtreeHashes = append(subtreeHashes, &middleHash)
				roots = append(roots, middleHash)
			}
			if tt.storeHoldsPastDeadline {
				for i := 0; i < 2*queuedSubtreeKeepConcurrency; i++ {
					other := chainhash.HashH([]byte{byte(i), 'k'})
					subtreeHashes = append(subtreeHashes, &other)
					roots = append(roots, other)
				}
			}

			if tt.storeHoldsPastDeadline || tt.subtreeMissing || tt.subtreePartial || tt.subtreeDataOnly || tt.lastSubtreeMissing {
				last, err := subtreepkg.NewTreeByLeafCount(2)
				require.NoError(t, err)
				require.NoError(t, last.AddNode(chainhash.HashH([]byte("last subtree transaction one")), 1, 100))
				require.NoError(t, last.AddNode(chainhash.HashH([]byte("last subtree transaction two")), 1, 100))
				lastHash = *last.RootHash()
				lastBytes, err = last.Serialize()
				require.NoError(t, err)
				subtreeHashes = append(subtreeHashes, &lastHash)
				roots = append(roots, lastHash)
				boundRoot, err = model.ComposeSubtreeRootsToMerkleRoot("queued keep test", roots)
				require.NoError(t, err)
			}

			header := &model.BlockHeader{Version: 1, HashPrevBlock: parent.Hash(), HashMerkleRoot: boundRoot, Timestamp: timestamp, Bits: bits}
			for met, _, _ := header.HasMetTargetDifficulty(); !met; met, _, _ = header.HasMetTargetDifficulty() {
				header.Nonce++
			}
			if tt.headerMissesTarget {
				for met, _, _ := header.HasMetTargetDifficulty(); met; met, _, _ = header.HasMetTargetDifficulty() {
					header.Nonce++
				}
			}

			block, err = model.NewBlock(header, block.CoinbaseTx, nil, block.TransactionCount, block.SizeInBytes, 0, 0)
			require.NoError(t, err)

			fileStore, deletions := realSubtreeStore(t, s.logger, s.settings)
			s.subtreeStore = fileStore

			var setDAHCalls atomic.Int32

			switch {
			case tt.storeFails:
				s.subtreeStore = failingSetDAHStore{Store: fileStore, calls: &setDAHCalls}
			case tt.storePanics:
				s.subtreeStore = panickingSetDAHStore{Store: fileStore}
			case tt.announcedAgain:
				s.subtreeStore = countingSetDAHStore{Store: fileStore, calls: &setDAHCalls}
			case tt.setDAHAcceptsMisses:
				s.subtreeStore = missAcceptingSetDAHStore{Store: fileStore}
			case tt.bindingPanics:
				s.subtreeStore = panicGetIoReaderStore{Store: fileStore}
			case tt.subtreeArrivesDuringKeep:
				s.subtreeStore = &arrivingSubtreeStore{Store: fileStore, key: middleHash}
			case tt.storeHoldsPastDeadline:
				s.subtreeStore = deadlineSetDAHStore{Store: fileStore, calls: &setDAHCalls}
				timeout := queuedKeepTimeout
				queuedKeepTimeout = 200 * time.Millisecond
				t.Cleanup(func() { queuedKeepTimeout = timeout })
			}

			if tt.forgedList {
				forged, err := subtreepkg.NewTreeByLeafCount(2)
				require.NoError(t, err)
				require.NoError(t, forged.AddCoinbaseNode())
				require.NoError(t, forged.AddNode(chainhash.HashH([]byte("unrelated transaction")), 1, 100))
				subtreeHash = *forged.RootHash()
				subtreeBytes, err = forged.Serialize()
				require.NoError(t, err)
				subtreeHashes = []*chainhash.Hash{&subtreeHash}
			}
			block.Subtrees = subtreeHashes
			block.Height = blockHeight

			if tt.claimedHeight != nil {
				block.Height = *tt.claimedHeight
			}

			if tt.subtreeDataOnly {
				require.NoError(t, fileStore.Set(ctx, middleHash[:], fileformat.FileTypeSubtreeData, []byte("subtree data")))
			}

			if tt.subtreePartial {
				require.NoError(t, fileStore.Set(ctx, middleHash[:], fileformat.FileTypeSubtree, []byte("subtree file")))
			}

			for _, fileType := range subtreeFileTypes {
				contents := []byte("subtree file")
				if fileType == fileformat.FileTypeSubtree {
					contents = subtreeBytes
				}
				require.NoError(t, fileStore.Set(ctx, subtreeHash[:], fileType, contents, options.WithDeleteAt(arrivalDAH)))

				if tt.permanent {
					require.NoError(t, fileStore.SetDAH(ctx, subtreeHash[:], fileType, 0))
				}
			}
			if tt.storeHoldsPastDeadline || tt.subtreeMissing || tt.subtreePartial || tt.subtreeDataOnly {
				require.NoError(t, fileStore.Set(ctx, lastHash[:], fileformat.FileTypeSubtree, lastBytes, options.WithDeleteAt(arrivalDAH)))
			}

			// The blocks ahead, each holding only its coinbase, were queued, and so checked, before
			// the block.
			counted := map[string]float64{}
			for _, result := range []string{queuedKeepResultKept, queuedKeepResultNotChecked, queuedKeepResultNotBound, queuedKeepResultNoSlot, queuedKeepResultDeadline, queuedKeepResultStoreFailure, queuedKeepResultAbsent, queuedKeepResultWaiting, queuedKeepResultDropped} {
				counted[result] = testutil.ToFloat64(prometheusBlockValidationQueuedKeeps.WithLabelValues(result))
			}

			for i, aheadHeader := range aheadHeaders {
				if tt.parentUnchecked || (tt.parentLate != "" && i == len(aheadHeaders)-1) {
					s.blockPriorityQueue.Add(processBlockFound{hash: aheadHeader.Hash(), baseURL: waitTestPeer}, PriorityChainExtending, 0)

					continue
				}

				aheadBlock, err := model.NewBlock(aheadHeader, block.CoinbaseTx, nil, 1, block.SizeInBytes, 0, 0)
				require.NoError(t, err)

				s.queueFetchedBlock(ctx, processBlockFound{hash: aheadHeader.Hash(), baseURL: waitTestPeer}, aheadBlock)
				require.True(t, s.blockPriorityQueue.Contains(*aheadHeader.Hash()), "setup: the block ahead must be queued")
			}

			if tt.holdFull {
				s.queuedKeepSlot()
				s.queuedKeepWaitingChildren = newWaitingChildren(0, queuedKeepWaitingSubtreesMax)
			}

			if tt.parentReadFails {
				trunk.failRead = aheadHeaders[len(aheadHeaders)-1].Hash()
				s.blockchainClient = trunk
			}

			if tt.parentLate == "stored during the check" {
				parentHeader := aheadHeaders[len(aheadHeaders)-1]
				trunk.headers[*parentHeader.Hash()] = parentHeader
				trunk.metas[*parentHeader.Hash()] = &model.BlockHeaderMeta{Height: blockHeight - 1, ChainWork: chainWork(int64(1000 + ahead))}
				trunk.hideOnce = &atomic.Pointer[chainhash.Hash]{}
				trunk.hideOnce.Store(parentHeader.Hash())
				s.blockchainClient = trunk
			}

			if tt.bindingSlotsTaken {
				require.True(t, s.queuedKeepBindSlots().TryAcquire(queuedKeepBindSlotsMax))
				t.Cleanup(func() { s.queuedKeepBindSlots().Release(queuedKeepBindSlotsMax) })

				wait := queuedKeepWait
				queuedKeepWait = 20 * time.Millisecond
				t.Cleanup(func() { queuedKeepWait = wait })
			}

			if tt.anotherKeepHolds {
				require.True(t, s.queuedKeepSlot().TryAcquire(1))

				if tt.anotherKeepEnds {
					time.AfterFunc(100*time.Millisecond, func() { s.queuedKeepSlot().Release(1) })
				} else {
					wait := queuedKeepWait
					queuedKeepWait = 20 * time.Millisecond
					t.Cleanup(func() { queuedKeepWait = wait })
				}
			}

			intakeCtx := ctx
			if tt.intakeCancelled {
				cancelledCtx, cancel := context.WithCancel(ctx)
				cancel()

				intakeCtx = cancelledCtx
			}

			s.queueFetchedBlock(intakeCtx, processBlockFound{hash: block.Hash(), baseURL: waitTestPeer}, block)
			require.True(t, s.blockPriorityQueue.Contains(*block.Hash()), "setup: the block must be queued")

			if tt.announcedAgain {
				s.queueFetchedBlock(ctx, processBlockFound{hash: block.Hash(), baseURL: "http://another-peer"}, block)
				require.Equal(t, int32(len(queuedSubtreeFileTypes)), setDAHCalls.Load(), "the second announcement keeps nothing")
			}

			if tt.parentLate != "" {
				parentHeader := aheadHeaders[len(aheadHeaders)-1]

				switch tt.parentLate {
				case "checked", "validated":
					held := s.queuedKeepWaiting().byParent[*parentHeader.Hash()]
					require.Len(t, held, 1, "the block waits for its parent")
					require.Nil(t, held[0].CoinbaseTx, "a held block keeps only its header and subtree list")
					require.Equal(t, block.Subtrees, held[0].Subtrees)
				}

				switch tt.parentLate {
				case "checked":
					parentBlock, err := model.NewBlock(parentHeader, block.CoinbaseTx, nil, 1, block.SizeInBytes, 0, 0)
					require.NoError(t, err)

					s.keepQueuedBlockSubtrees(ctx, parentBlock)
				case "validated":
					trunk.headers[*parentHeader.Hash()] = parentHeader
					trunk.metas[*parentHeader.Hash()] = &model.BlockHeaderMeta{Height: blockHeight - 1, ChainWork: chainWork(int64(1000 + ahead))}
					s.finishProcessedBlock(0, processBlockFound{hash: parentHeader.Hash(), baseURL: waitTestPeer}, nil)
				}

				keptCounter := prometheusBlockValidationQueuedKeeps.WithLabelValues(queuedKeepResultKept)
				require.Eventually(t, func() bool { return testutil.ToFloat64(keptCounter) == counted[queuedKeepResultKept]+1 }, 10*time.Second, 10*time.Millisecond, "the waiting block's keep runs")
				require.Eventually(t, func() bool { return s.queuedKeepSlot().TryAcquire(1) }, 10*time.Second, 10*time.Millisecond, "the waiting block's keep ends")
				s.queuedKeepSlot().Release(1)
				require.Eventually(t, func() bool {
					waiting := s.queuedKeepWaiting()
					waiting.mu.Lock()
					defer waiting.mu.Unlock()

					return len(waiting.order) == 0 && !waiting.draining
				}, 10*time.Second, 10*time.Millisecond, "the released block leaves the hold and the drain ends")
			}

			wantResult := queuedKeepResultKept

			switch {
			case tt.parentUnchecked && !tt.forgedList && !tt.parentReadFails:
				wantResult = queuedKeepResultWaiting
			case tt.parentReadFails:
				wantResult = queuedKeepResultNotChecked
			case tt.wrongBits || tt.futureTimestamp || tt.headerMissesTarget || tt.oldParent:
				wantResult = queuedKeepResultNotChecked
			case tt.forgedList || tt.lastSubtreeMissing || tt.bindingPanics:
				wantResult = queuedKeepResultNotBound
			case tt.anotherKeepHolds && !tt.anotherKeepEnds, tt.bindingSlotsTaken:
				wantResult = queuedKeepResultNoSlot
			case tt.storeHoldsPastDeadline:
				wantResult = queuedKeepResultDeadline
			case tt.storeFails || tt.storePanics:
				wantResult = queuedKeepResultStoreFailure
			case tt.subtreeMissing || tt.subtreeDataOnly:
				wantResult = queuedKeepResultAbsent
			}

			for result, before := range counted {
				want := before
				if result == wantResult || (tt.parentLate != "" && result == queuedKeepResultWaiting) || (tt.holdFull && result == queuedKeepResultDropped) {
					want++
				}

				require.Equal(t, want, testutil.ToFloat64(prometheusBlockValidationQueuedKeeps.WithLabelValues(result)), "keeps counted as %s", result)
			}
			if tt.forgedList {
				require.True(t, slices.ContainsFunc(warnings.warned(), func(warning string) bool {
					return strings.Contains(warning, "merkle root does not match")
				}), "the forged list is rejected by its merkle binding: %v", warnings.warned())
			}

			_, remembered := s.queuedKeepChecked().get(*block.Hash())
			require.Equal(t, wantResult != queuedKeepResultNotChecked && !tt.parentUnchecked, remembered, "only a checked header is remembered for its children")

			if tt.parentUnchecked {
				_, held := s.queuedKeepWaiting().byParent[*block.Header.HashPrevBlock]
				require.Equal(t, !tt.forgedList && !tt.parentReadFails && !tt.holdFull, held, "a block waits for an absent parent, not an unread one, and only once its list is bound")
			}

			stillHeld := tt.anotherKeepHolds && !tt.anotherKeepEnds
			require.Equal(t, !stillHeld, s.queuedKeepSlot().TryAcquire(1), "a keep frees its slot when it ends, and leaves another keep's slot alone")

			if !tt.bindingSlotsTaken {
				require.Eventually(t, func() bool {
					if !s.queuedKeepBindSlots().TryAcquire(queuedKeepBindSlotsMax) {
						return false
					}

					s.queuedKeepBindSlots().Release(queuedKeepBindSlotsMax)

					return true
				}, 5*time.Second, 10*time.Millisecond, "a binding frees its slot when it ends")
			}

			if tt.storeFails {
				require.Equal(t, int32(len(queuedSubtreeFileTypes)), setDAHCalls.Load(), "a subtree is kept once")
			}

			if tt.storeHoldsPastDeadline {
				require.Less(t, setDAHCalls.Load(), int32(len(block.Subtrees)*len(queuedSubtreeFileTypes)), "the keep stops starting subtrees once it sees its deadline")
				require.True(t, slices.ContainsFunc(warnings.warned(), func(warning string) bool {
					return strings.Contains(warning, "stopped at its deadline")
				}), "the deadline stop is logged: %v", warnings.warned())
			}

			scheduled, _, err := deletions.ListScheduledBlobDeletions(ctx, &blockchainsql.ListFilters{Limit: 10})
			require.NoError(t, err)

			if tt.permanent {
				require.Empty(t, scheduled, "a permanent file stays permanent")

				return
			}

			wantScheduled := len(subtreeFileTypes)
			if tt.storeHoldsPastDeadline || tt.subtreeMissing || tt.subtreePartial || tt.subtreeDataOnly {
				wantScheduled++
			}
			require.Len(t, scheduled, wantScheduled)

			wantDAH := arrivalDAH
			if tt.kept {
				wantDAH = keptDAH
			}

			for _, deletion := range scheduled {
				require.Equal(t, wantDAH, deletion.DeleteAtHeight, "file type %s", deletion.FileType)
			}

			// The pruner at the tip before the block deletes what is due by then.
			due, err := deletions.GetPendingBlobDeletions(ctx, blockHeight-1-safetyWindow, 10)
			require.NoError(t, err)

			if !tt.kept {
				require.Len(t, due, wantScheduled, "files the keep did not reach keep their arrival height")

				return
			}

			require.Empty(t, due, "the pruner must not delete a queued block's subtree files before the node reaches it")
		})
	}

	t.Run("the keep height stops at the highest height", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		s, _, _ := newProcessBlockFoundHarness(ctx, t)
		s.settings.GlobalBlockHeightRetention = retention
		s.settings.SubtreeValidation.BlockHeightRetentionAdjustment = 0

		require.Equal(t, uint32(1000)+retention, s.queuedKeepHeight(1000))
		require.Equal(t, ^uint32(0), s.queuedKeepHeight(^uint32(0)-5), "retention past the cap must not wrap")
		require.Equal(t, ^uint32(0), s.queuedKeepHeight(^uint32(0)))
	})

	t.Run("checked headers drop the lowest past their bound, and add only a higher one", func(t *testing.T) {
		checked := newCheckedHeaders(2)
		header := func(version int32) *model.BlockHeader {
			return &model.BlockHeader{Version: uint32(version), HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}} //nolint:gosec // a small test version
		}
		at10, at5, at20, at1, alsoAt10 := header(1), header(2), header(3), header(4), header(5)

		// Added out of height order, so dropping the oldest would drop the block at 10; a second
		// header at the lowest height held must not push the first out.
		for _, added := range []*blockchain.BranchHeader{{Header: at10, Height: 10}, {Header: at5, Height: 5}, {Header: at5, Height: 5}, {Header: at20, Height: 20}, {Header: at1, Height: 1}, {Header: alsoAt10, Height: 10}} {
			checked.add(added)
		}

		for _, held := range []struct {
			header *model.BlockHeader
			found  bool
		}{{at10, true}, {at20, true}, {at5, false}, {at1, false}, {alsoAt10, false}} {
			_, found := checked.get(*held.header.Hash())
			require.Equal(t, held.found, found, "only the two highest headers are held")
		}

		require.Len(t, checked.headers, 2, "a header added twice is held once")
	})

	t.Run("blocks waiting for a parent drop the oldest past their bounds, and leave them only through the drain", func(t *testing.T) {
		parentA, parentB := chainhash.HashH([]byte("parent a")), chainhash.HashH([]byte("parent b"))
		child := func(parent *chainhash.Hash, nonce uint32, subtrees int) *model.Block {
			block := &model.Block{Header: &model.BlockHeader{Version: 1, HashPrevBlock: parent, HashMerkleRoot: &chainhash.Hash{}, Nonce: nonce}}
			for range subtrees {
				block.Subtrees = append(block.Subtrees, &chainhash.Hash{})
			}

			return block
		}

		// drain releases parent and takes every ready block, as the drain goroutine does.
		drain := func(waiting *waitingChildren, parent chainhash.Hash) []*model.Block {
			waiting.release(parent)

			var taken []*model.Block
			for block := waiting.next(); block != nil; block = waiting.next() {
				taken = append(taken, block)
			}

			return taken
		}

		waiting := newWaitingChildren(2, 4)
		first, second, third, tooLarge := child(&parentA, 1, 1), child(&parentA, 2, 1), child(&parentB, 3, 1), child(&parentB, 4, 5)
		require.Empty(t, waiting.add(first))
		require.Empty(t, waiting.add(second))
		require.Empty(t, waiting.add(second), "a block added twice is held once")
		require.Equal(t, []*model.Block{first}, waiting.add(third), "the oldest block is dropped and reported")
		require.Equal(t, []*model.Block{tooLarge}, waiting.add(tooLarge), "a block listing more subtrees than the bound is not held")
		require.Equal(t, []*model.Block{second}, drain(waiting, parentA))
		require.Equal(t, []*model.Block{third}, drain(waiting, parentB))
		require.Empty(t, drain(waiting, parentA), "drained blocks are no longer held")

		heavy, heavier := child(&parentA, 5, 3), child(&parentB, 6, 3)
		require.Empty(t, waiting.add(heavy))
		require.Equal(t, []*model.Block{heavy}, waiting.add(heavier), "the oldest block goes when the subtree bound is passed")
		require.Equal(t, 3, waiting.subtrees)

		ready := newWaitingChildren(2, 8)
		readyA, readyB, later := child(&parentA, 7, 1), child(&parentA, 8, 1), child(&parentB, 9, 1)
		ready.add(readyA)
		ready.add(readyB)
		require.True(t, ready.release(parentA), "the first release starts the drain")
		require.False(t, ready.release(parentA), "a release while the drain runs starts no second one")
		require.Equal(t, []*model.Block{readyA}, ready.add(later), "a ready block counts against the bound until the drain takes it")
		require.Equal(t, readyB, ready.next())
		require.Nil(t, ready.next(), "the drain ends when nothing is ready")
		require.True(t, ready.release(parentB), "a release after the drain ended starts it again")
		require.Equal(t, later, ready.next())
	})

	t.Run("the chain-work rule reads the blockchain store's own chain work and best block", func(t *testing.T) {
		tSettings := test.CreateBaseTestSettings(t)
		tSettings.ChainCfgParams = &chaincfg.RegressionNetParams

		store := newDifficultyStore(t, tSettings)
		client, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, store, nil, nil)
		require.NoError(t, err)

		genesis, err := model.NewBlockFromMsgBlock(tSettings.ChainCfgParams.GenesisBlock, nil)
		require.NoError(t, err)

		genesisHeader := genesis.Header

		first := mineQueuedHeader(genesisHeader, genesisHeader.Bits, genesisHeader.Timestamp+600)
		tipHeader := mineQueuedHeader(first, first.Bits, first.Timestamp+600)
		storeDifficultyHeaders(t, tSettings, store, []*model.BlockHeader{first, tipHeader})

		s := &Server{logger: ulogger.TestLogger{}, settings: tSettings, blockchainClient: client}

		height, _, err := s.checkedQueuedBlockHeight(t.Context(), mineQueuedHeader(tipHeader, tipHeader.Bits, tipHeader.Timestamp+600))
		require.NoError(t, err, "a child of the stored tip has more work than the best block")
		require.Equal(t, uint32(3), height)

		_, _, err = s.checkedQueuedBlockHeight(t.Context(), mineQueuedHeader(first, first.Bits, tipHeader.Timestamp+1))
		require.ErrorContains(t, err, "not above the best block's", "a sibling of the tip has only the best block's work")
	})
}

// mineQueuedHeader is a header on parent with bits and timestamp, its nonce ground to meet its target.
func mineQueuedHeader(parent *model.BlockHeader, bits model.NBit, timestamp uint32) *model.BlockHeader {
	header := &model.BlockHeader{Version: 1, HashPrevBlock: parent.Hash(), HashMerkleRoot: &chainhash.Hash{}, Timestamp: timestamp, Bits: bits}
	for met, _, _ := header.HasMetTargetDifficulty(); !met; met, _, _ = header.HasMetTargetDifficulty() {
		header.Nonce++
	}

	return header
}

// arrivingSubtreeStore stores key's subtree file on the first extension of its subtree file, which
// still finds it missing, as a file arriving mid-keep would.
type arrivingSubtreeStore struct {
	blob.Store
	key     chainhash.Hash
	arrived atomic.Bool
}

func (s *arrivingSubtreeStore) SetDAH(ctx context.Context, key []byte, fileType fileformat.FileType, dah uint32, opts ...options.FileOption) error {
	if fileType == fileformat.FileTypeSubtree && bytes.Equal(key, s.key[:]) && s.arrived.CompareAndSwap(false, true) {
		if err := s.Store.Set(ctx, key, fileType, []byte("arrived mid-keep")); err != nil {
			return err
		}

		return errors.NewNotFoundError("subtree %s not stored yet", s.key.String())
	}

	return s.Store.SetDAH(ctx, key, fileType, dah, opts...)
}

// panicGetIoReaderStore panics on every read, as a deserializer might on a malformed peer file.
type panicGetIoReaderStore struct {
	blob.Store
}

func (panicGetIoReaderStore) GetIoReader(context.Context, []byte, fileformat.FileType, ...options.FileOption) (io.ReadCloser, error) {
	panic("reading a malformed subtree file")
}

// missAcceptingSetDAHStore returns nil from SetDAH for a missing file, as the memory and S3 stores do.
type missAcceptingSetDAHStore struct {
	blob.Store
}

func (s missAcceptingSetDAHStore) SetDAH(ctx context.Context, key []byte, fileType fileformat.FileType, dah uint32, opts ...options.FileOption) error {
	if err := s.Store.SetDAH(ctx, key, fileType, dah, opts...); err != nil && !subtreeAbsent(err) {
		return err
	}

	return nil
}

// headerTrunkClient stores headers with their metas, best being the best block, and passes every
// other call on.
type headerTrunkClient struct {
	blockchain.ClientI
	headers map[chainhash.Hash]*model.BlockHeader
	metas   map[chainhash.Hash]*model.BlockHeaderMeta
	best    chainhash.Hash
	// hideOnce, when set, names a stored header the first lookup misses, as if it were stored
	// just after that lookup.
	hideOnce *atomic.Pointer[chainhash.Hash]
	// failRead, when set, names a header whose every lookup fails with a storage error.
	failRead *chainhash.Hash
}

func (c headerTrunkClient) GetBlockHeader(_ context.Context, hash *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	if c.failRead != nil && *c.failRead == *hash {
		return nil, nil, errors.NewStorageError("reading block %s failed", hash.String())
	}

	if c.hideOnce != nil {
		if hidden := c.hideOnce.Load(); hidden != nil && *hidden == *hash && c.hideOnce.CompareAndSwap(hidden, nil) {
			return nil, nil, errors.NewNotFoundError("block %s is not stored yet", hash.String())
		}
	}

	header, ok := c.headers[*hash]
	if !ok {
		return nil, nil, errors.NewNotFoundError("block %s is not stored", hash.String())
	}

	return header, c.metas[*hash], nil
}

func (c headerTrunkClient) GetBestBlockHeader(_ context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	return c.headers[c.best], c.metas[c.best], nil
}

// countingSetDAHStore counts delete-at height changes and passes them on.
type countingSetDAHStore struct {
	blob.Store
	calls *atomic.Int32
}

func (c countingSetDAHStore) SetDAH(ctx context.Context, key []byte, fileType fileformat.FileType, dah uint32, opts ...options.FileOption) error {
	c.calls.Add(1)

	return c.Store.SetDAH(ctx, key, fileType, dah, opts...)
}

// failingSetDAHStore fails every delete-at height change with a store error, counting them.
type failingSetDAHStore struct {
	blob.Store
	calls *atomic.Int32
}

func (f failingSetDAHStore) SetDAH(context.Context, []byte, fileformat.FileType, uint32, ...options.FileOption) error {
	f.calls.Add(1)

	return errors.NewStorageError("disk unavailable")
}

// deadlineSetDAHStore holds every delete-at height change until its context ends, counting them.
type deadlineSetDAHStore struct {
	blob.Store
	calls *atomic.Int32
}

func (d deadlineSetDAHStore) SetDAH(ctx context.Context, _ []byte, _ fileformat.FileType, _ uint32, _ ...options.FileOption) error {
	<-ctx.Done()
	d.calls.Add(1)

	return ctx.Err()
}

// panickingSetDAHStore panics in every delete-at height change.
type panickingSetDAHStore struct {
	blob.Store
}

func (panickingSetDAHStore) SetDAH(context.Context, []byte, fileformat.FileType, uint32, ...options.FileOption) error {
	panic("store bug")
}

// TestNoDeleteBeforeLastReader pins, for each path that sets a subtree file's delete-at height,
// that a pruner pass removes no file a waiting block still needs and leaves no file on disk without
// a deletion row, so the pruner neither strands a block nor leaks a file it will never remove.
func TestNoDeleteBeforeLastReader(t *testing.T) {
	for _, tt := range []struct {
		name  string
		setup deleteSafetyRow
	}{
		{"tip 20 blocks below a queued block", queueAboveLaggingTip(false)},
		{"a queued block's meta written again at its arrival height", queueAboveLaggingTip(true)},
		{"setMined fails once, pruner runs, retry", failSetMinedOnce(false, false)},
		{"a subtree data file written again after a failed setMined", failSetMinedOnce(true, false)},
		{"a permanent data file stays permanent after a failed setMined", failSetMinedOnce(false, true)},
		{"body written after its delete height passed", catchupWritesStoredBlockBody},
		{"lanes mined step, reorg files of a subtree stored before its block", minedStepKeepsReorgFiles},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := deletesafety.New(t, ulogger.TestLogger{}, test.CreateBaseTestSettings(t))

			pruneAt, after := tt.setup(t, h)
			h.Prune(pruneAt)
			h.RequireSafe(t)

			if after != nil {
				after()
			}
		})
	}
}
