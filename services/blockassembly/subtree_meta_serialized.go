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
// record keeps, 0 for none.
type serializedInpointsMap interface {
	// AppendSerialized appends TxInpoints.Serialize's output for hash.
	AppendSerialized(dst []byte, hash chainhash.Hash) (out []byte, position uint64, found bool, err error)
	// AppendMetaInpoints is AppendSerialized, refusing inpoints whose parent
	// hashes were never set, as Meta.Serialize does for every node but the first.
	AppendMetaInpoints(dst []byte, hash chainhash.Hash) (out []byte, position uint64, found bool, err error)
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
// then looked up in deletedTxs as a node the map does not have is. When positions is not nil it
// has one element per node and receives each node's lane position from the same read, 0 for the
// coinbase placeholder, and a node without a valid one fails the build.
func buildSubtreeMetaBytes(subtree *subtreepkg.Subtree, parents serializedInpointsMap, deletedTxs *txmap.SyncedMap[chainhash.Hash, subtreeprocessor.DeletedTx], positions []uint64, readFailed func(node chainhash.Hash, err error)) ([]byte, error) {
	nodes := subtree.Nodes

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

			if positions != nil {
				positions[idx] = lane.None
			}

			continue
		}

		var (
			position uint64
			found    bool
			err      error
		)

		if idx == 0 {
			out, position, found, err = parents.AppendSerialized(out, node.Hash)
		} else {
			out, position, found, err = parents.AppendMetaInpoints(out, node.Hash)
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

			position = deleted.LanePosition
		}

		if positions != nil {
			if !lane.Valid(position) {
				return nil, errors.NewProcessingError("node %s has no valid lane position", node.Hash.String())
			}

			positions[idx] = position
		}
	}

	return out, nil
}
