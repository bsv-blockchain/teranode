package model

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
)

// LaneParentObserver is told of each parent record block validation's parent check reads, at
// utxostore_laneMigration shadow, so lanes can answer the same check from its index and count
// agreement (util/lanereader). It never changes the check's verdict. coinbase is whether the parent
// is a coinbase, read in the same Get. ObserveParent may be called from many goroutines at once,
// and must not hold on to blockIDs.
type LaneParentObserver interface {
	ObserveParent(parentHash chainhash.Hash, lanePosition uint64, blockIDs []uint32, coinbase bool)
}

type laneParentObserverKey struct{}

// ContextWithLaneParentObserver returns ctx carrying observer for Block.Valid's parent check. A
// context without one, the case at off, reads exactly the fields it read before lanes.
func ContextWithLaneParentObserver(ctx context.Context, observer LaneParentObserver) context.Context {
	if observer == nil {
		return ctx
	}

	return context.WithValue(ctx, laneParentObserverKey{}, observer)
}

func laneParentObserverFrom(ctx context.Context) LaneParentObserver {
	observer, _ := ctx.Value(laneParentObserverKey{}).(LaneParentObserver)

	return observer
}

// LaneParentJudge answers block validation's parent check at utxostore_laneMigration lanes, where
// the mined write has stopped and a parent's record lists no block it was mined in after the
// switch. It judges the parent by its lane position against the lane rows of the block's own chain
// (util/lanereader). coinbase is whether the parent is a coinbase, read in the same Get.
// JudgeParent may be called from many goroutines at once.
type LaneParentJudge interface {
	JudgeParent(parentHash chainhash.Hash, lanePosition uint64, coinbase bool) LaneParentVerdict
}

// LaneParentVerdict is a LaneParentJudge's answer for one parent. With none of its fields set, no
// block the index holds took the parent's position.
type LaneParentVerdict struct {
	// Mined is set when a block of the chain took the position, by a row or below a lane's floor.
	Mined bool
	// OffChain is set, with the block in OffChainBlockID, when the position is not taken on the
	// chain but a loaded block off it took it.
	OffChain        bool
	OffChainBlockID uint32
	// ByRecord is set for a coinbase the index does not judge, one outside the coinbase lane: it was
	// created before lanes with its block in its record, so its record's block IDs decide, as today.
	ByRecord bool
	// Unjudged names why the index cannot say (a lanereader kind, such as not_loaded); empty when it
	// can. Such a parent is retried, never passed.
	Unjudged string
}

type laneParentJudgeKey struct{}

// ContextWithLaneParentJudge returns ctx carrying judge for Block.Valid's parent check, at lanes. A
// context without one, the case at off and shadow, judges from the records' block IDs.
func ContextWithLaneParentJudge(ctx context.Context, judge LaneParentJudge) context.Context {
	if judge == nil {
		return ctx
	}

	return context.WithValue(ctx, laneParentJudgeKey{}, judge)
}

func laneParentJudgeFrom(ctx context.Context) LaneParentJudge {
	judge, _ := ctx.Value(laneParentJudgeKey{}).(LaneParentJudge)

	return judge
}
