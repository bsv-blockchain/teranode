package aerospike

import (
	"bytes"
	"context"
	"encoding/binary"
	"slices"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/utxopersister"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
)

// trimsExternalAtCreate reports whether a large transaction is stored as the outputs that can be spent
// (.outputs) rather than in full (.tx): utxostore_trimExternalBelowCheckpoint is on, the caller
// proved the block is on the checkpointed chain (utxo.WithCheckpointProven, which quick validation
// passes), and every block the create carries is at or below the highest hardcoded checkpoint.
func (s *Store) trimsExternalAtCreate(bItem *BatchStoreItem) bool {
	if !s.settings.UtxoStore.TrimExternalBelowCheckpoint || !bItem.proven || len(bItem.blockIDs) == 0 ||
		bItem.conflicting || bItem.creating || catchupCheckpointConfigured(s.settings) {
		return false
	}

	checkpoints := s.settings.ChainCfgParams.Checkpoints
	if !model.BelowCheckpoint(checkpoints, bItem.blockHeight) {
		return false
	}

	// Every block the create carries, as TrimExternalTx requires of the record.
	for _, height := range bItem.blockHeights {
		if !model.BelowCheckpoint(checkpoints, height) {
			return false
		}
	}

	return true
}

// externalTxBlob returns the bytes and file type the external store keeps for a large
// transaction with inputs. A trimmed one keeps exactly the outputs GetBinsToStore gives a utxo
// hash, judged at the same height, so the outputs file and the record agree slot for slot. A
// transaction whose .outputs file would not be smaller than the transaction keeps .tx.
func (s *Store) externalTxBlob(bItem *BatchStoreItem) ([]byte, fileformat.FileType) {
	if !s.trimsExternalAtCreate(bItem) {
		return bItem.tx.ExtendedBytes(), fileformat.FileTypeTx
	}

	genesis := s.settings.ChainCfgParams.GenesisActivationHeight

	wrapper := utxopersister.UTXOWrapper{TxID: *bItem.txHash, Height: bItem.blockHeight, Coinbase: bItem.isCoinbase}

	for i, output := range bItem.tx.Outputs {
		if output == nil || output.LockingScript == nil {
			continue
		}

		if utxo.ShouldStoreOutputAsUTXO(output, bItem.blockHeight, genesis) {
			wrapper.UTXOs = append(wrapper.UTXOs, &utxopersister.UTXO{Index: uint32(i), Value: output.Satoshis, Script: *output.LockingScript}) // nolint:gosec
		}
	}

	blob := wrapper.Bytes()
	if len(blob) >= bItem.tx.Size() || !outputsFileReadable(&wrapper, s.trimOutputBound()) {
		return bItem.tx.ExtendedBytes(), fileformat.FileTypeTx
	}

	return blob, fileformat.FileTypeOutputs
}

// externalFileOverwrite is the option a create with inputs adds to its external file write. A trimmed
// create overwrites an .outputs file already there; a create without inputs (the seeder's) does not. A .tx file of the same txid holds the same bytes and
// is re-hashed when read, but an .outputs file left by a UTXO snapshot seed holds only the outputs
// that were unspent at the snapshot, and readers do not re-hash .outputs.
func externalFileOverwrite(fileType fileformat.FileType) []options.FileOption {
	if fileType != fileformat.FileTypeOutputs {
		return nil
	}

	return []options.FileOption{options.WithAllowOverwrite(true)}
}

// Keep the reference bin small enough to fit alongside the master record's other bins.
// A trimmed transaction with more inputs keeps no references: its record gets binBodySkipped.
const maxTrimmedInputReferences = 1024

// trimInputLimit is the most inputs a trimmed transaction keeps references for:
// maxTrimmedInputReferences, or trimInputLimitForTest when set, a negative value meaning none.
func (s *Store) trimInputLimit() int {
	if s.trimInputLimitForTest != 0 {
		return max(s.trimInputLimitForTest, 0)
	}

	return maxTrimmedInputReferences
}

// trimmedRecordBin is the bin a record gets beside its .outputs file: the parent of each input, or,
// past trimInputLimit, binBodySkipped, which readers take as a record stored without its inputs.
func (s *Store) trimmedRecordBin(inputs []*bt.Input) *aerospike.Bin {
	if len(inputs) > s.trimInputLimit() {
		return aerospike.NewBin(binBodySkipped, true)
	}

	return aerospike.NewBin(fields.Inputs.String(), trimmedInputReferences(inputs))
}

func trimmedInputReferences(inputs []*bt.Input) []interface{} {
	references := make([]interface{}, len(inputs))
	for i, input := range inputs {
		ref := make([]byte, 36)
		copy(ref, input.PreviousTxIDChainHash()[:])
		binary.LittleEndian.PutUint32(ref[32:], input.PreviousTxOutIndex)
		references[i] = ref
	}

	return references
}

func trimmedTxInpoints(bins aerospike.BinMap) (subtree.TxInpoints, error) {
	references, ok := bins[fields.Inputs.String()].([]interface{})
	if !ok {
		return subtree.TxInpoints{}, errors.NewStorageError("trimmed transaction has no input references")
	}

	inputs := make([]*bt.Input, len(references))
	for i, value := range references {
		ref, ok := value.([]byte)
		if !ok || len(ref) != 36 {
			return subtree.TxInpoints{}, errors.NewStorageError("trimmed transaction input reference %d is malformed", i)
		}

		hash, err := chainhash.NewHash(ref[:32])
		if err != nil {
			return subtree.TxInpoints{}, errors.NewStorageError("trimmed transaction input reference %d has an invalid hash", i, err)
		}

		inputs[i] = &bt.Input{PreviousTxOutIndex: binary.LittleEndian.Uint32(ref[32:])}
		if err := inputs[i].PreviousTxIDAdd(hash); err != nil {
			return subtree.TxInpoints{}, errors.NewStorageError("trimmed transaction input reference %d could not be decoded", i, err)
		}
	}

	return subtree.NewTxInpointsFromInputs(inputs)
}

// TrimExternalOutcome says what TrimExternalTx did with one transaction.
type TrimExternalOutcome string

const (
	TrimExternalTrimmed         TrimExternalOutcome = "trimmed"
	TrimExternalWouldTrim       TrimExternalOutcome = "would-trim"
	TrimExternalAlreadyTrimmed  TrimExternalOutcome = "already-trimmed"
	TrimExternalNoSaving        TrimExternalOutcome = "no-saving"
	TrimExternalNoRecord        TrimExternalOutcome = "no-record"
	TrimExternalNotExternal     TrimExternalOutcome = "not-external"
	TrimExternalNotMined        TrimExternalOutcome = "not-mined"
	TrimExternalConflicting     TrimExternalOutcome = "conflicting"
	TrimExternalCreating        TrimExternalOutcome = "creating"
	TrimExternalAboveCheckpoint TrimExternalOutcome = "above-checkpoint"
	TrimExternalBeyondReadBound TrimExternalOutcome = "beyond-read-bound"
	TrimExternalOverridden      TrimExternalOutcome = "checkpoint-override"
)

var trimExternalBins = []string{
	fields.External.String(), fields.BlockIDs.String(), fields.BlockHeights.String(), fields.UnminedSince.String(),
	fields.Conflicting.String(), fields.Creating.String(), fields.IsCoinbase.String(), fields.TotalUtxos.String(),
	fields.TotalExtraRecs.String(), fields.Utxos.String(),
}

// TrimExternalTx replaces the full transaction file (.tx) of a large transaction mined at or below
// the highest of provenCheckpoints with the outputs file (.outputs) holding only the outputs its
// record counts as spendable, as utxostore_trimExternalBelowCheckpoint does at create.
// provenCheckpoints are the hardcoded checkpoints the caller found on the node's stored best
// chain; a block above the last of them can still be un-mined. It is for files written before
// that setting was on, and it is meant to run with the node stopped.
//
// The kept outputs come from the record: an output is kept when its utxos slot holds a hash, and
// that hash must equal the one computed from the re-hashed .tx, or nothing is written. The
// .outputs file is written durably (the file and its directory synced, or the write fails) and
// read back, and the parent of each input (past trimInputLimit, binBodySkipped instead) is added to
// the record and read back, before .tx is deleted. With
// dryRun it checks everything and writes nothing.
func (s *Store) TrimExternalTx(ctx context.Context, txHash *chainhash.Hash, provenCheckpoints []chaincfg.Checkpoint, dryRun bool) (TrimExternalOutcome, error) {
	key, keyErr := aerospike.NewKey(s.namespace, s.setName, txHash[:])
	if keyErr != nil {
		return "", errors.NewProcessingError("[TrimExternalTx][%s] could not build the record key", txHash.String(), keyErr)
	}

	rec, aErr := s.client.Get(util.GetAerospikeReadPolicy(s.settings), key, trimExternalBins...)
	if aErr != nil {
		if errors.Is(aErr, aerospike.ErrKeyNotFound) {
			return TrimExternalNoRecord, nil
		}

		return "", errors.NewStorageError("[TrimExternalTx][%s] could not read the record", txHash.String(), aErr)
	}

	if outcome, skip := trimExternalSkip(rec.Bins, provenCheckpoints); skip {
		return outcome, nil
	}

	if catchupCheckpointConfigured(s.settings) {
		return TrimExternalOverridden, nil
	}

	txExists, err := s.externalStore.Exists(ctx, txHash[:], fileformat.FileTypeTx)
	if err != nil {
		return "", errors.NewStorageError("[TrimExternalTx][%s] could not check for the .tx file", txHash.String(), err)
	}

	if !txExists {
		outputsExist, err := s.externalStore.Exists(ctx, txHash[:], fileformat.FileTypeOutputs)
		if err != nil {
			return "", errors.NewStorageError("[TrimExternalTx][%s] could not check for the .outputs file", txHash.String(), err)
		}

		if outputsExist {
			return TrimExternalAlreadyTrimmed, nil
		}

		return "", errors.NewStorageError("[TrimExternalTx][%s] the record is external but neither .tx nor .outputs exists", txHash.String())
	}

	// Re-hashes the parsed transaction against txHash (see readExternalTransaction).
	tx, _, err := s.readExternalTransaction(ctx, *txHash, false)
	if err != nil {
		return "", err
	}

	slots, err := s.recordUtxoHashes(txHash, rec.Bins)
	if err != nil {
		return "", err
	}

	isCoinbase, _ := rec.Bins[fields.IsCoinbase.String()].(bool)

	heights, _ := processBlockHeights(rec.Bins)
	creationHeight := creationHeightFromBlockHeights(heights, s.settings.ChainCfgParams.GenesisActivationHeight)

	wrapper, err := spendableOutputsFromRecord(txHash, tx, slots, creationHeight, isCoinbase)
	if err != nil {
		return "", err
	}

	// As at create: a transaction whose .outputs file would not be smaller keeps .tx.
	blob := wrapper.Bytes()
	if len(blob) >= tx.Size() {
		return TrimExternalNoSaving, nil
	}

	if !outputsFileReadable(wrapper, s.trimOutputBound()) {
		return TrimExternalBeyondReadBound, nil
	}

	if dryRun {
		return TrimExternalWouldTrim, nil
	}

	// Overwrite rather than trust an .outputs file left by an earlier run, which may not be on disk.
	durable := []options.FileOption{options.WithDeleteAt(0), options.WithAllowOverwrite(true), options.WithRequireDurable()}
	if err = s.writeExternalFile(ctx, txHash, fileformat.FileTypeOutputs, blob, durable...); err != nil {
		return "", errors.NewStorageError("[TrimExternalTx][%s] could not write the .outputs file", txHash.String(), err)
	}

	written, err := s.externalStore.Get(ctx, txHash[:], fileformat.FileTypeOutputs)
	if err != nil {
		return "", errors.NewStorageError("[TrimExternalTx][%s] could not read the .outputs file back", txHash.String(), err)
	}

	// A 2.0 file holds its output index after the outputs.
	want := blob
	if index, indexed := outputIndexFor(fileformat.FileTypeOutputs, blob); indexed {
		want = append(slices.Clip(blob), index...)
	}

	if !bytes.Equal(written, want) {
		return "", errors.NewStorageError("[TrimExternalTx][%s] the .outputs file holds other bytes than the outputs built from .tx; .tx kept", txHash.String())
	}

	// Publish parent references, or the marker past trimInputLimit, before removing .tx, so
	// GetMeta remains complete.
	writePolicy := util.GetAerospikeWritePolicy(s.settings, 0)
	writePolicy.RecordExistsAction = aerospike.UPDATE_ONLY
	writePolicy.Expiration = aerospike.TTLDontUpdate
	bin := s.trimmedRecordBin(tx.Inputs)
	if err = s.client.PutBins(writePolicy, key, bin); err != nil {
		return "", errors.NewStorageError("[TrimExternalTx][%s] could not store the %s bin; .tx kept", txHash.String(), bin.Name, err)
	}

	// Read the bin back, as the .outputs file is, before .tx goes.
	stored, aErr := s.client.Get(util.GetAerospikeReadPolicy(s.settings), key, bin.Name)
	if aErr != nil {
		return "", errors.NewStorageError("[TrimExternalTx][%s] could not read the %s bin back; .tx kept", txHash.String(), bin.Name, aErr)
	}

	if !sameTrimmedBin(stored.Bins[bin.Name], bin.Value.GetObject()) {
		return "", errors.NewStorageError("[TrimExternalTx][%s] the record's %s bin holds other values than were written; .tx kept", txHash.String(), bin.Name)
	}

	if err = s.externalStore.Del(ctx, txHash[:], fileformat.FileTypeTx); err != nil {
		return "", errors.NewStorageError("[TrimExternalTx][%s] could not delete the .tx file", txHash.String(), err)
	}

	return TrimExternalTrimmed, nil
}

// trimOutputBound is the output index from which readExternalTransaction refuses an outputs
// file. A test may lower it to reach the guard without a 16-million-output transaction.
func (s *Store) trimOutputBound() uint64 {
	if s.trimOutputBoundForTest > 0 {
		return s.trimOutputBoundForTest
	}

	return maxExternalOutputCount(s.settings)
}

// outputsFileReadable reports whether readExternalTransaction will rebuild an outputs file
// holding wrapper: it refuses one whose highest output index reaches bound.
func outputsFileReadable(wrapper *utxopersister.UTXOWrapper, bound uint64) bool {
	for _, kept := range wrapper.UTXOs {
		if uint64(kept.Index) >= bound {
			return false
		}
	}

	return true
}

// sameTrimmedBin reports whether value, a bin read back from the record, holds exactly want: the
// marker or the input references trimmedRecordBin wrote.
func sameTrimmedBin(value, want interface{}) bool {
	if marker, ok := want.(bool); ok {
		got, isBool := value.(bool)
		return isBool && got == marker
	}

	wantRefs, _ := want.([]interface{})

	return sameInputReferences(value, wantRefs)
}

// sameInputReferences reports whether value, an inputs bin read from the record, holds exactly want.
func sameInputReferences(value interface{}, want []interface{}) bool {
	got, ok := value.([]interface{})
	if !ok || len(got) != len(want) {
		return false
	}

	for i := range got {
		gotRef, _ := got[i].([]byte)
		wantRef, _ := want[i].([]byte)

		if !bytes.Equal(gotRef, wantRef) {
			return false
		}
	}

	return true
}

// trimExternalSkip reports why a record is not trimmed, if it is not: it must be external, mined
// on blocks all at or below the highest of provenCheckpoints, not conflicting and not mid-create.
func trimExternalSkip(bins aerospike.BinMap, provenCheckpoints []chaincfg.Checkpoint) (TrimExternalOutcome, bool) {
	if external, _ := bins[fields.External.String()].(bool); !external {
		return TrimExternalNotExternal, true
	}

	if creating, _ := bins[fields.Creating.String()].(bool); creating {
		return TrimExternalCreating, true
	}

	if conflicting, _ := bins[fields.Conflicting.String()].(bool); conflicting {
		return TrimExternalConflicting, true
	}

	heights, _ := processBlockHeights(bins)
	if bins[fields.UnminedSince.String()] != nil || len(heights) == 0 {
		return TrimExternalNotMined, true
	}

	for _, h := range heights {
		if !model.BelowCheckpoint(provenCheckpoints, h) {
			return TrimExternalAboveCheckpoint, true
		}
	}

	return "", false
}

// recordUtxoHashes returns the utxo hash of every output slot of the record, master and page
// records together, nil for an output the record never counted as spendable.
func (s *Store) recordUtxoHashes(txHash *chainhash.Hash, bins aerospike.BinMap) ([][]byte, error) {
	totalUtxos, ok := bins[fields.TotalUtxos.String()].(int)
	if !ok || totalUtxos < 0 {
		return nil, errors.NewStorageError("[TrimExternalTx][%s] the record has no totalUtxos", txHash.String())
	}

	slots := make([][]byte, totalUtxos)

	if err := fillUtxoHashes(txHash, bins, 0, slots, s.recordSlots(totalUtxos, 0)); err != nil {
		return nil, err
	}

	// A missing or wrong page count would leave outputs on unread pages looking unspendable.
	totalExtraRecs, _ := bins[fields.TotalExtraRecs.String()].(int)
	if wantPages := (max(totalUtxos, 1) - 1) / s.utxoBatchSize; totalExtraRecs != wantPages {
		return nil, errors.NewStorageError("[TrimExternalTx][%s] the record has totalExtraRecs %d, but %d outputs need %d page records", txHash.String(), totalExtraRecs, totalUtxos, wantPages)
	}

	for recordNum := 1; recordNum <= totalExtraRecs; recordNum++ {
		pageKey, keyErr := aerospike.NewKey(s.namespace, s.setName, uaerospike.CalculateKeySourceInternal(txHash, uint32(recordNum))) // nolint:gosec
		if keyErr != nil {
			return nil, errors.NewProcessingError("[TrimExternalTx][%s] could not build the key of page record %d", txHash.String(), recordNum, keyErr)
		}

		page, aErr := s.client.Get(util.GetAerospikeReadPolicy(s.settings), pageKey, fields.Utxos.String())
		if aErr != nil {
			return nil, errors.NewStorageError("[TrimExternalTx][%s] could not read page record %d", txHash.String(), recordNum, aErr)
		}

		if err := fillUtxoHashes(txHash, page.Bins, recordNum*s.utxoBatchSize, slots, s.recordSlots(totalUtxos, recordNum)); err != nil {
			return nil, err
		}
	}

	return slots, nil
}

// recordSlots is how many output slots record recordNum of a transaction with totalUtxos outputs
// holds: utxoBatchSize, or fewer in the last record.
func (s *Store) recordSlots(totalUtxos, recordNum int) int {
	return max(0, min(s.utxoBatchSize, totalUtxos-recordNum*s.utxoBatchSize))
}

// fillUtxoHashes copies the utxo hash of each slot in one record's utxos bin into slots from
// offset on. A slot is nil, a 32-byte hash, or the hash followed by spending data. The bin must
// hold exactly want slots.
func fillUtxoHashes(txHash *chainhash.Hash, bins aerospike.BinMap, offset int, slots [][]byte, want int) error {
	list, ok := bins[fields.Utxos.String()].([]interface{})
	if !ok {
		return errors.NewStorageError("[TrimExternalTx][%s] missing or malformed utxos bin (%T) at offset %d", txHash.String(), bins[fields.Utxos.String()], offset)
	}

	if len(list) != want {
		return errors.NewStorageError("[TrimExternalTx][%s] the record at offset %d holds %d output slots, not %d", txHash.String(), offset, len(list), want)
	}

	for i, entry := range list {
		if offset+i >= len(slots) {
			return errors.NewStorageError("[TrimExternalTx][%s] the record holds more output slots than totalUtxos (%d)", txHash.String(), len(slots))
		}

		if entry == nil {
			continue
		}

		raw, ok := entry.([]byte)
		if !ok || len(raw) < chainhash.HashSize {
			return errors.NewStorageError("[TrimExternalTx][%s] malformed utxos slot %d", txHash.String(), offset+i)
		}

		slots[offset+i] = raw[:chainhash.HashSize]
	}

	return nil
}

// spendableOutputsFromRecord builds the outputs file for tx from the outputs whose record slot
// holds a hash, checking each hash against the output. The slot count must equal the output
// count.
func spendableOutputsFromRecord(txHash *chainhash.Hash, tx *bt.Tx, slots [][]byte, height uint32, isCoinbase bool) (*utxopersister.UTXOWrapper, error) {
	if len(slots) != len(tx.Outputs) {
		return nil, errors.NewStorageError("[TrimExternalTx][%s] the record has %d output slots and .tx has %d outputs", txHash.String(), len(slots), len(tx.Outputs))
	}

	wrapper := &utxopersister.UTXOWrapper{TxID: *txHash, Height: height, Coinbase: isCoinbase}

	for i, slot := range slots {
		if slot == nil {
			continue
		}

		output := tx.Outputs[i]
		if output == nil || output.LockingScript == nil {
			return nil, errors.NewStorageError("[TrimExternalTx][%s] the record holds a hash for output %d, which .tx does not have", txHash.String(), i)
		}

		hash, err := util.UTXOHash(txHash, uint32(i), output.LockingScript, output.Satoshis) // nolint:gosec
		if err != nil {
			return nil, errors.NewProcessingError("[TrimExternalTx][%s] could not hash output %d", txHash.String(), i, err)
		}

		if !bytes.Equal(hash[:], slot) {
			return nil, errors.NewStorageError("[TrimExternalTx][%s] output %d does not match the record's utxo hash; .tx kept", txHash.String(), i)
		}

		wrapper.UTXOs = append(wrapper.UTXOs, &utxopersister.UTXO{Index: uint32(i), Value: output.Satoshis, Script: *output.LockingScript}) // nolint:gosec
	}

	return wrapper, nil
}
