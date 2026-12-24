// Package sql implements the blockchain.Store interface using SQL database backends.
// It provides concrete SQL-based implementations for all blockchain operations
// defined in the interface, with support for different SQL engines.
//
// This file contains helper functions for processing block-related database operations.
// These utilities handle common tasks such as scanning database rows, converting between
// database representations and model objects, and processing query results efficiently.
package sql

import (
	"database/sql"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/model/time"
	"github.com/bsv-blockchain/teranode/util"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// maxResultPrealloc bounds how many result slots a query may preallocate from a
// caller-supplied count or height range. The slice still grows to whatever the
// query actually returns, so this changes no result - it only stops a request
// that names an enormous range from turning into an enormous allocation before
// a single row has been read.
const maxResultPrealloc = 16384

// preallocFor converts a requested result count into a safe preallocation size.
func preallocFor(requested uint64) int {
	if requested > maxResultPrealloc {
		return maxResultPrealloc
	}

	if requested < 1 {
		return 1
	}

	return int(requested)
}

// preallocForRange converts a [startHeight, endHeight] window into a safe
// preallocation size, treating a reversed range as empty instead of
// underflowing uint32 subtraction into ~4 billion.
func preallocForRange(startHeight, endHeight uint32) int {
	if endHeight < startHeight {
		return 1
	}

	return preallocFor(uint64(endHeight-startHeight) + 1)
}

// processBlockRows processes SQL query results for blocks and converts them to model.BlockInfo objects.
// If includeHash is true, it expects the hash field to be included in the query results.
func (s *SQL) processBlockRows(rows *sql.Rows) ([]*model.BlockInfo, error) {
	blockInfos := make([]*model.BlockInfo, 0)

	for rows.Next() {
		info, err := s.scanBlockRow(rows)
		if err != nil {
			return nil, err
		}

		blockInfos = append(blockInfos, info)
	}

	if err := rows.Err(); err != nil {
		return nil, errors.NewStorageError("failed to read block info rows", err)
	}

	return blockInfos, nil
}

// scanBlockRow scans a single row from the SQL result set and converts it to a BlockInfo object.
func (s *SQL) scanBlockRow(rows *sql.Rows) (*model.BlockInfo, error) {
	var (
		hashPrevBlock  []byte
		hashMerkleRoot []byte
		coinbaseBytes  []byte
		nBits          []byte
		seenAt         time.CustomTime
	)

	header := &model.BlockHeader{}
	info := &model.BlockInfo{}

	err := rows.Scan(
		&header.Version,
		&header.Timestamp,
		&nBits,
		&header.Nonce,
		&hashPrevBlock,
		&hashMerkleRoot,
		&info.TransactionCount,
		&info.Size,
		&coinbaseBytes,
		&info.Height,
		&seenAt,
	)

	if err != nil {
		return nil, errors.NewStorageError("failed to scan row", err)
	}

	// Process nBits
	bits, err := model.NewNBitFromSlice(nBits)
	if err != nil {
		return nil, errors.NewStorageError("scanBlockRow: malformed n_bits (length %d, expected 4) for block height %d", len(nBits), info.Height, err)
	}

	header.Bits = *bits

	// Process previous block hash
	header.HashPrevBlock, err = chainhash.NewHash(hashPrevBlock)
	if err != nil {
		return nil, errors.NewProcessingError("failed to convert hashPrevBlock", err)
	}

	// Process merkle root hash
	header.HashMerkleRoot, err = chainhash.NewHash(hashMerkleRoot)
	if err != nil {
		return nil, errors.NewProcessingError("failed to convert hashMerkleRoot", err)
	}

	// Set the block header bytes
	info.BlockHeader = header.Bytes()

	// Process coinbase transaction if available
	if len(coinbaseBytes) > 0 {
		// Parse coinbase transaction
		coinbaseTx, err := bt.NewTxFromBytes(coinbaseBytes)
		if err != nil {
			return nil, errors.NewProcessingError("failed to convert coinbaseTx", err)
		}

		// Calculate coinbase value
		info.CoinbaseValue = 0
		for _, output := range coinbaseTx.Outputs {
			info.CoinbaseValue += output.Satoshis
		}

		// Extract miner information - handle errors gracefully for invalid blocks
		info.Miner, err = util.ExtractCoinbaseMinerRaw(coinbaseTx, s.rawMinerTag)
		if err != nil {
			// For invalid blocks, the coinbase may be malformed, so we just log and continue
			s.logger.Debugf("failed to extract miner (block may be invalid): %v", err)
			info.Miner = ""
		}
	}

	// Set the timestamp
	info.SeenAt = timestamppb.New(seenAt.Time)

	return info, nil
}

// processFullBlockRows processes SQL query results and converts them to model.Block objects.
// It iterates through all rows and constructs complete Block objects with all fields populated.
func (s *SQL) processFullBlockRows(rows *sql.Rows) ([]*model.Block, error) {
	blocks := make([]*model.Block, 0)

	for rows.Next() {
		block, err := s.scanFullBlockRow(rows)
		if err != nil {
			return nil, err
		}
		blocks = append(blocks, block)
	}

	if err := rows.Err(); err != nil {
		return nil, errors.NewStorageError("failed to read block rows", err)
	}

	return blocks, nil
}

// scanFullBlockRow scans a single row and constructs a complete Block object.
// Expects columns in order: ID, version, block_time, n_bits, nonce, previous_hash, merkle_root,
//
//	tx_count, size_in_bytes, coinbase_tx, subtree_count, subtrees, height, coinbase_bump
func (s *SQL) scanFullBlockRow(rows *sql.Rows) (*model.Block, error) {
	var (
		subtreeCount     uint64
		transactionCount uint64
		sizeInBytes      uint64
		subtreeBytes     []byte
		hashPrevBlock    []byte
		hashMerkleRoot   []byte
		coinbaseTx       []byte
		coinbaseBump     []byte
		height           uint32
		nBits            []byte
	)

	block := &model.Block{
		Header: &model.BlockHeader{},
	}

	err := rows.Scan(
		&block.ID,
		&block.Header.Version,
		&block.Header.Timestamp,
		&nBits,
		&block.Header.Nonce,
		&hashPrevBlock,
		&hashMerkleRoot,
		&transactionCount,
		&sizeInBytes,
		&coinbaseTx,
		&subtreeCount,
		&subtreeBytes,
		&height,
		&coinbaseBump,
	)
	if err != nil {
		return nil, errors.NewStorageError("failed to scan row", err)
	}

	bits, err := model.NewNBitFromSlice(nBits)
	if err != nil {
		return nil, errors.NewStorageError("scanFullBlockRow: malformed n_bits (length %d, expected 4) for block height %d", len(nBits), height, err)
	}

	block.Header.Bits = *bits

	block.Header.HashPrevBlock, err = chainhash.NewHash(hashPrevBlock)
	if err != nil {
		return nil, errors.NewStorageError("failed to convert hashPrevBlock", err)
	}

	block.Header.HashMerkleRoot, err = chainhash.NewHash(hashMerkleRoot)
	if err != nil {
		return nil, errors.NewStorageError("failed to convert hashMerkleRoot", err)
	}

	block.TransactionCount = transactionCount
	block.SizeInBytes = sizeInBytes

	if len(coinbaseTx) > 0 {
		block.CoinbaseTx, err = bt.NewTxFromBytes(coinbaseTx)
		if err != nil {
			return nil, errors.NewProcessingError("failed to convert coinbaseTx", err)
		}
	}

	err = block.SubTreesFromBytes(subtreeBytes)
	if err != nil {
		return nil, errors.NewProcessingError("failed to convert subtrees", err)
	}

	block.Height = height
	block.CoinbaseBUMP = coinbaseBump

	return block, nil
}
