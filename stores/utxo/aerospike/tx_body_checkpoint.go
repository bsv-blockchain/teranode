package aerospike

import (
	"slices"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
)

// highestCheckpoint is the highest hardcoded checkpoint of the active network, 0 when it has none.
func (s *Store) highestCheckpoint() uint32 {
	if s.settings == nil || s.settings.ChainCfgParams == nil {
		return 0
	}

	return model.HighestCheckpointHeight(s.settings.ChainCfgParams.Checkpoints)
}

// skipsTxBodyAtCreate reports whether an inline create stores no inputs and only the outputs it
// gives a utxo hash: utxostore_skipTxBodyBelowCheckpoint is on and every block the create carries is
// at or below the highest hardcoded checkpoint, where nothing can be un-mined. A conflicting create,
// a transaction passed without inputs, and a node configured with a catch-up checkpoint keep the
// whole body. The decision must match bodyNotRetained, which reads it back from blockHeights.
func (s *Store) skipsTxBodyAtCreate(tx *bt.Tx, blockHeight uint32, blockIDs, blockHeights []uint32, conflicting bool) bool {
	if !s.settings.UtxoStore.SkipTxBodyBelowCheckpoint || conflicting || len(tx.Inputs) == 0 ||
		len(blockIDs) == 0 || len(blockHeights) == 0 || catchupCheckpointConfigured(s.settings) {
		return false
	}

	highest := s.highestCheckpoint()
	if highest == 0 || blockHeight > highest {
		return false
	}

	return allAtOrBelow(blockHeights, highest)
}

// bodyNotRetained reports whether bins are those of an inline record created without its body by
// skipsTxBodyAtCreate: no inputs bin, not external, and every block height at or below the highest
// checkpoint. Every other inline record has the bin, a seeded one as an empty list. bins must hold
// blockHeights (bodyCheckBinNames adds it). It does not read the setting: a record stays body-less
// after the setting is turned off.
func (s *Store) bodyNotRetained(bins aerospike.BinMap) bool {
	if bins[fields.Inputs.String()] != nil {
		return false
	}

	if external, _ := bins[fields.External.String()].(bool); external {
		return false
	}

	heights, err := processBlockHeights(bins)
	if err != nil || len(heights) == 0 {
		return false
	}

	highest := s.highestCheckpoint()

	return highest > 0 && allAtOrBelow(heights, highest)
}

// bodyCheckBinNames returns the bin names to read for expanded, adding blockHeights when expanded
// decodes the inputs and does not already read it, so bodyNotRetained can tell a body-less record
// from a damaged one. The bin is read, not decoded: expanded is unchanged, so a record without
// blockHeights (unmined, a page record) does not fail a field nobody asked for.
func bodyCheckBinNames(expanded []fields.FieldName) []string {
	names := fields.FieldNamesToStrings(expanded)

	if slices.Contains(expanded, fields.Inputs) && !slices.Contains(expanded, fields.BlockHeights) {
		names = append(names, fields.BlockHeights.String())
	}

	return names
}

// keptOutputs is the outputs bin of a body-less record: each output that has a utxo hash, and an
// empty slot where utxos has one, so the outputs and utxos bins agree slot for slot.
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
	return tSettings.BlockValidation.CatchupCheckpointHash != "" || tSettings.BlockValidation.CatchupCheckpointHeight != 0
}

func allAtOrBelow(heights []uint32, highest uint32) bool {
	for _, height := range heights {
		if height > highest {
			return false
		}
	}

	return true
}
