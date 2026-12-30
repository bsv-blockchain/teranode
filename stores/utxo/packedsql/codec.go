package packedsql

import (
	"encoding/binary"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/spend"
)

const (
	slotHashSize = 32
	// A spend slot holds the spending data (spender txid and input index) and the height the spend
	// was made at, little-endian. A slot of zeros is unspent.
	spendingDataSize = 36
	slotSpendSize    = spendingDataSize + 4

	blockRefSize = 12

	flagCoinbase     = int16(1)
	flagFrozen       = int16(2)
	flagConflicting  = int16(4)
	flagLocked       = int16(8)
	flagHasOverrides = int16(16)

	guardFlagsMask = flagFrozen | flagConflicting | flagLocked | flagHasOverrides
)

func packSpendingData(sd *spend.SpendingData) []byte {
	b := make([]byte, spendingDataSize)
	if sd == nil || sd.TxID == nil {
		return b
	}

	copy(b, sd.TxID[:])
	binary.LittleEndian.PutUint32(b[slotHashSize:], uint32(sd.Vin)) //nolint:gosec

	return b
}

// packSpendSlot returns the slot of an output spent by sd at height.
func packSpendSlot(sd *spend.SpendingData, height uint32) []byte {
	return binary.LittleEndian.AppendUint32(packSpendingData(sd), height)
}

func unpackSpendingData(b []byte) *spend.SpendingData {
	if len(b) < spendingDataSize {
		return nil
	}

	allZero := true

	for _, c := range b[:spendingDataSize] {
		if c != 0 {
			allZero = false
			break
		}
	}

	if allZero {
		return nil
	}

	txid, err := chainhash.NewHash(b[:slotHashSize])
	if err != nil {
		return nil
	}

	return &spend.SpendingData{
		TxID: txid,
		Vin:  int(binary.LittleEndian.Uint32(b[slotHashSize:spendingDataSize])),
	}
}

func packOffsetBlob(items [][]byte) []byte {
	n := len(items)
	headerLen := 4 + 4*(n+1)
	total := headerLen

	for _, item := range items {
		total += len(item)
	}

	blob := make([]byte, headerLen, total)
	binary.LittleEndian.PutUint32(blob, uint32(n)) //nolint:gosec

	offset := uint32(headerLen) //nolint:gosec

	for i, item := range items {
		binary.LittleEndian.PutUint32(blob[4+4*i:], offset)
		offset += uint32(len(item)) //nolint:gosec
		blob = append(blob, item...)
	}

	binary.LittleEndian.PutUint32(blob[4+4*n:], offset)

	return blob
}

// offsetBlobCount returns the number of items. It checks that the blob holds an offset for each of
// them, so the result is safe to allocate by.
func offsetBlobCount(blob []byte) (int, error) {
	if len(blob) < 8 {
		return 0, errors.NewProcessingError("offset blob corrupt: length %d is shorter than an empty blob", len(blob))
	}

	n := binary.LittleEndian.Uint32(blob)

	if int64(n) > int64(len(blob)/4-2) {
		return 0, errors.NewProcessingError("offset blob corrupt: header count %d does not fit blob length %d", n, len(blob))
	}

	return int(n), nil
}

func offsetBlobRange(blob []byte, i int) (uint32, uint32, error) {
	n, err := offsetBlobCount(blob)
	if err != nil {
		return 0, 0, err
	}

	if i < 0 || i >= n {
		return 0, 0, errors.NewProcessingError("offset blob index %d out of range (count %d)", i, n)
	}

	start := binary.LittleEndian.Uint32(blob[4+4*i:])
	end := binary.LittleEndian.Uint32(blob[4+4*(i+1):])

	if end < start || int(end) > len(blob) {
		return 0, 0, errors.NewProcessingError("offset blob corrupt at index %d", i)
	}

	return start + 1, end - start, nil
}

func offsetBlobItem(blob []byte, i int) ([]byte, error) {
	start, length, err := offsetBlobRange(blob, i)
	if err != nil {
		return nil, err
	}

	return blob[start-1 : start-1+length], nil
}

func packBlockRefs(infos []utxo.MinedBlockInfo) []byte {
	b := make([]byte, 0, len(infos)*blockRefSize)

	for _, info := range infos {
		b = appendBlockRef(b, info)
	}

	return b
}

func unpackBlockRefs(b []byte) ([]uint32, []uint32, []int) {
	n := len(b) / blockRefSize
	ids := make([]uint32, 0, n)
	heights := make([]uint32, 0, n)
	subtreeIdxs := make([]int, 0, n)

	for i := 0; i < n; i++ {
		off := i * blockRefSize
		ids = append(ids, binary.LittleEndian.Uint32(b[off:]))
		heights = append(heights, binary.LittleEndian.Uint32(b[off+4:]))
		subtreeIdxs = append(subtreeIdxs, int(binary.LittleEndian.Uint32(b[off+8:])))
	}

	return ids, heights, subtreeIdxs
}

func appendBlockRef(b []byte, info utxo.MinedBlockInfo) []byte {
	for i := 0; i+blockRefSize <= len(b); i += blockRefSize {
		if binary.LittleEndian.Uint32(b[i:]) == info.BlockID {
			return b
		}
	}

	ref := make([]byte, blockRefSize)
	binary.LittleEndian.PutUint32(ref, info.BlockID)
	binary.LittleEndian.PutUint32(ref[4:], info.BlockHeight)
	binary.LittleEndian.PutUint32(ref[8:], uint32(info.SubtreeIdx)) //nolint:gosec

	return append(b, ref...)
}

func removeBlockRef(b []byte, blockID uint32) []byte {
	out := make([]byte, 0, len(b))

	for i := 0; i+blockRefSize <= len(b); i += blockRefSize {
		if binary.LittleEndian.Uint32(b[i:]) != blockID {
			out = append(out, b[i:i+blockRefSize]...)
		}
	}

	return out
}

func pageOfVout(vout, pageSize uint32) uint32 {
	return vout / pageSize
}

func slotOfVout(vout, pageSize uint32) uint32 {
	return vout % pageSize
}
