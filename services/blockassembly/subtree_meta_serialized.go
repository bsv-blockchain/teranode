package blockassembly

import (
	"encoding/binary"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	txmap "github.com/bsv-blockchain/go-tx-map"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockassembly/subtreeprocessor"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// serializedInpointsMap is a parent tx map that keeps inpoints serialized (SplitTxInpointsMap in
// memory, DiskTxMap on disk). It copies a record into dst before it releases the record, so the
// bytes stay valid whatever the owner does to the map next, and returns the lane position that
// record keeps, 0 for none. A non-nil parents also gets the parents' lane positions of the same
// record appended.
type serializedInpointsMap interface {
	// AppendSerialized appends TxInpoints.Serialize's output for hash.
	AppendSerialized(dst []byte, hash chainhash.Hash, parents *[]uint64) (out []byte, position uint64, found bool, err error)
	// AppendMetaInpoints is AppendSerialized, refusing inpoints whose parent
	// hashes were never set, as Meta.Serialize does for every node but the first.
	AppendMetaInpoints(dst []byte, hash chainhash.Hash, parents *[]uint64) (out []byte, position uint64, found bool, err error)
}

// subtreeLanes is what the lane positions file of a subtree holds, collected by the pass that
// builds its meta.
type subtreeLanes struct {
	own     []uint64 // one per node, lane.None for the coinbase placeholder
	parents []uint64 // the parents' positions, node by node in the order of the node's parents
	counts  []uint32 // the number of parents of each node
}

// reset empties l for a build over nodes nodes, so a retried build starts again.
func (l *subtreeLanes) reset(nodes int) {
	l.own = make([]uint64, nodes)
	l.counts = make([]uint32, nodes)
	l.parents = l.parents[:0]
}

// set keeps the positions of node idx, whose parents' positions are the ones appended to l.parents
// since it held from of them. It fails unless the node has a valid own position and one for each
// of its count parents.
func (l *subtreeLanes) set(idx int, node chainhash.Hash, own uint64, from int, count uint32) error {
	if !lane.Valid(own) {
		return errors.NewProcessingError("node %s has no valid lane position", node.String())
	}

	if !(lane.TxPositions{Parents: l.parents[from:]}).HasParents(int(count)) {
		return errors.NewProcessingError("node %s has no valid lane position for each of its %d parents", node.String(), count)
	}

	l.own[idx], l.counts[idx] = own, count

	return nil
}

func (l *subtreeLanes) parentCount(node int) int {
	return int(l.counts[node])
}

var (
	_ serializedInpointsMap = (*subtreeprocessor.SplitTxInpointsMap)(nil)
	_ serializedInpointsMap = (*subtreeprocessor.DiskTxMap)(nil)
)

var emptyInpointsWire = [4]byte{} // TxInpoints.Serialize of inpoints without parents

// buildSubtreeMetaBytes returns what subtreepkg.Meta.Serialize returns for the
// subtree with the inpoints of every node, without decoding the inpoints and
// encoding them again: it appends the stored wire bytes of each node to the
// output. Meta.Serialize's layout is the root hash, the node count, then the
// inpoints of every node in order; TestBuildSubtreeMetaBytes_MatchesSubtreeMeta
// pins this to its output.
//
// A node the map does not have is looked up in deletedTxs, the backup of the
// txs removed while the subtree was being stored. It fails where building the
// Meta and serializing it fails: a node with no inpoints anywhere, inpoints
// that cannot be serialized, or parent hashes that were never set on any node
// but the first.
//
// A node whose record cannot be read, a storage error, is reported to readFailed, when not nil, and
// then looked up in deletedTxs as a node the map does not have is. When lanes is not nil it
// receives each node's lane positions, its own and its parents', from the same read, and a node
// without a valid own position and one for each parent fails the build.
func buildSubtreeMetaBytes(subtree *subtreepkg.Subtree, parents serializedInpointsMap, deletedTxs *txmap.SyncedMap[chainhash.Hash, subtreeprocessor.DeletedTx], lanes *subtreeLanes, readFailed func(node chainhash.Hash, err error)) ([]byte, error) {
	nodes := subtree.Nodes

	var parentPositions *[]uint64

	if lanes != nil {
		lanes.reset(len(nodes))
		parentPositions = &lanes.parents
	}

	// root hash, node count, and for a typical tx one parent with a vout or two
	out := make([]byte, 0, chainhash.HashSize+4+len(nodes)*(4+chainhash.HashSize+8))
	out = append(out, subtree.RootHash()[:]...)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(nodes))) //nolint:gosec // bounded by the subtree size

	for idx, node := range nodes {
		if node.Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
			if idx != 0 {
				return nil, errors.NewProcessingError("parent tx hashes are not set for the coinbase placeholder at node %d", idx)
			}

			out = append(out, emptyInpointsWire[:]...)

			if lanes != nil {
				lanes.own[idx] = lane.None
			}

			continue
		}

		var (
			position uint64
			found    bool
			err      error
		)

		// where the node's inpoints and its parents' positions start
		at, from := len(out), 0
		if lanes != nil {
			from = len(lanes.parents)
		}

		if idx == 0 {
			out, position, found, err = parents.AppendSerialized(out, node.Hash, parentPositions)
		} else {
			out, position, found, err = parents.AppendMetaInpoints(out, node.Hash, parentPositions)
		}

		if err != nil {
			if !errors.Is(err, errors.ErrStorageError) {
				return nil, errors.NewProcessingError("inpoints of node %s cannot be serialized", node.Hash.String(), err)
			}

			if readFailed != nil {
				readFailed(node.Hash, err)
			}

			found = false
		}

		if !found {
			if deletedTxs == nil {
				return nil, errors.NewProcessingError("inpoints of node %s not found", node.Hash.String())
			}

			deleted, ok := deletedTxs.Get(node.Hash)
			if !ok {
				return nil, errors.NewProcessingError("inpoints of node %s not found in the parent tx map or the deleted txs", node.Hash.String())
			}

			if idx != 0 && deleted.Inpoints.ParentTxHashes == nil {
				return nil, errors.NewProcessingError("parent tx hashes are not set for node %s", node.Hash.String())
			}

			out, err = deleted.Inpoints.AppendSerialized(out)
			if err != nil {
				return nil, errors.NewProcessingError("inpoints of node %s cannot be serialized", node.Hash.String(), err)
			}

			position = deleted.Positions.Own

			if lanes != nil {
				lanes.parents = append(lanes.parents, deleted.Positions.Parents...)
			}
		}

		if lanes != nil {
			// the serialized inpoints start with their parent count
			if err := lanes.set(idx, node.Hash, position, from, binary.LittleEndian.Uint32(out[at:])); err != nil {
				return nil, err
			}
		}
	}

	return out, nil
}
