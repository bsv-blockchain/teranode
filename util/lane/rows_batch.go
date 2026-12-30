package lane

// BlockRowSet is the map rows to write for one block, for a call that writes many blocks' rows at
// once (blockchain.Store.WriteLaneMapBatch). Each row keeps its own tag.
type BlockRowSet struct {
	BlockID uint32
	Rows    []MapRow
}

// RowsMode says how a batch write treats a block that already holds rows.
type RowsMode uint8

const (
	// RowsInsert makes the block's rows exactly the given rows, as InsertLaneMapRows does: a block
	// holding nothing gets them, one holding the same rows is left as it is, and one holding
	// different rows fails the whole batch.
	RowsInsert RowsMode = iota

	// RowsUnion adds the given rows to what the block holds, lane by lane, as AddLaneMapPositions
	// does: in each lane the rows given, the lane's rows become the union of what it lists and the
	// given positions, and the block's other lanes are kept. A lane the block holds no rows in gets
	// the given rows as they are, tags kept. It fails when a lane that holds rows and needs new ones
	// holds or is given a seeded range row (RowTagSeededRange), since the rebuilt rows would lose the
	// tag.
	RowsUnion
)

// MaxRowsBatch is the most blocks one batch write takes. Each block takes one lock in a table of
// fixed size, so a larger batch could run the database out of locks.
const MaxRowsBatch = 2000
