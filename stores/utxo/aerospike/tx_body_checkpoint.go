package aerospike

import (
	"slices"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
)

// skipsTxBodyAtCreate reports whether an inline create stores no inputs and only the outputs it
// gives a utxo hash: utxostore_skipTxBodyBelowCheckpoint is on, block validation's quick path created
// it (utxo.WithCheckpointProven), and the create's height and every block it carries pass
// model.BelowCheckpoint. A height alone is not enough: block assembly's reorg restore
// recreates transactions with mined-block information and then un-mines them. A conflicting create,
// a transaction passed without inputs, and a node configured with a catch-up checkpoint keep the
// whole body. So does a creating record: its inputs are not spent yet, and the roll-forward that
// completes it reads them from the record.
func (s *Store) skipsTxBodyAtCreate(tx *bt.Tx, blockHeight uint32, blockIDs, blockHeights []uint32, conflicting, creating, checkpointProven bool) bool {
	if !s.settings.UtxoStore.SkipTxBodyBelowCheckpoint || !checkpointProven || conflicting || creating || len(tx.Inputs) == 0 ||
		len(blockIDs) == 0 || len(blockHeights) == 0 || catchupCheckpointConfigured(s.settings) ||
		s.settings.ChainCfgParams == nil {
		return false
	}

	checkpoints := s.settings.ChainCfgParams.Checkpoints
	if !model.BelowCheckpoint(checkpoints, blockHeight) {
		return false
	}

	for _, height := range blockHeights {
		if !model.BelowCheckpoint(checkpoints, height) {
			return false
		}
	}

	return true
}

// binBodySkipped marks a record stored without its inputs bin: an inline one skipsTxBodyAtCreate
// wrote, or an external one trimmed with more inputs than trimInputLimit. A missing inputs
// bin without it reads as before: an inpoints read fails, and fields.Tx returns a transaction with
// no inputs.
const binBodySkipped = "noBody"

// bodyNotRetained reports whether the bins of a record, read with the inputs bin and binBodySkipped,
// hold no inputs bin and the marker. The marker alone decides, so the
// answer does not change when the setting is turned off or blocks are added to or removed from the
// record.
func bodyNotRetained(bins aerospike.BinMap) bool {
	skipped, _ := bins[binBodySkipped].(bool)

	return skipped && bins[fields.Inputs.String()] == nil
}

// binNoParentOutputs marks a record created without parent outputs (utxo.WithSkipExtendedInputs).
// Its stored inputs carry an empty script and 0 satoshis in place of the outputs they spend, and
// withoutParentOutputs reads them back without either, as the SQL store does.
const binNoParentOutputs = "noParents"

// withBodySkippedBin adds binBodySkipped, which bodyNotRetained needs, and binNoParentOutputs to a
// read of the inputs bin.
func withBodySkippedBin(names []string) []string {
	if !slices.Contains(names, fields.Inputs.String()) || slices.Contains(names, binBodySkipped) {
		return names
	}

	return append(slices.Clip(names), binBodySkipped, binNoParentOutputs)
}

// withoutParentOutputs returns tx unchanged unless bins mark a record created without parent
// outputs. Then it returns a copy whose inputs carry no parent output, so PreviousOutputsDecorate
// fetches the real one. tx itself, which can be a cached external transaction, is not changed.
func withoutParentOutputs(bins aerospike.BinMap, tx *bt.Tx) *bt.Tx {
	if marked, _ := bins[binNoParentOutputs].(bool); !marked || tx == nil {
		return tx
	}

	undecorated := &bt.Tx{
		Inputs:   make([]*bt.Input, len(tx.Inputs)),
		Outputs:  tx.Outputs,
		Version:  tx.Version,
		LockTime: tx.LockTime,
	}

	for i, input := range tx.Inputs {
		copied := *input
		copied.PreviousTxScript = nil
		copied.PreviousTxSatoshis = 0
		undecorated.Inputs[i] = &copied
	}

	return undecorated
}

// keptOutputs is the outputs bin of a body-less record: each output that has a utxo hash, and an
// empty slot where the utxos slot is empty, so the outputs and utxos bins agree slot for slot.
func keptOutputs(outputs, utxos []interface{}) []interface{} {
	kept := make([]interface{}, len(outputs))

	for i := range outputs {
		if utxos[i] != nil {
			kept[i] = outputs[i]
		}
	}

	return kept
}

// catchupCheckpointConfigured reports whether catch-up may prove headers against a configured
// checkpoint instead of the hardcoded ones. Then a height at or below the hardcoded checkpoint does
// not prove the block is on the checkpointed chain, so every body is kept.
func catchupCheckpointConfigured(tSettings *settings.Settings) bool {
	return tSettings.BlockValidation.CatchupCheckpointHash != "" && tSettings.BlockValidation.CatchupCheckpointHeight != 0
}
