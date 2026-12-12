// Package utxo provides UTXO (Unspent Transaction Output) management for the BSV Blockchain Teranode implementation.
package utxo

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	safeconversion "github.com/bsv-blockchain/go-safe-conversion"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/util"
)

// utxoPreimageScratchCap is the initial capacity for the UTXO-hash preimage
// scratch buffer: comfortably fits a txid (32B) + index varint + locking
// script + satoshis varint for typical outputs. UTXOHashInto grows it safely
// if an unusually large script exceeds this.
const utxoPreimageScratchCap = 256

// CalculateUtxoStatus determines the status of a UTXO based on its spending state
// and coinbase maturity requirements.
//
// Parameters:
//   - spendingTxID: The ID of the transaction that spends this UTXO, or nil if unspent
//   - coinbaseSpendingHeight: The height at which a coinbase UTXO becomes spendable
//   - blockHeight: The current block height
//
// Returns:
//   - Status: The calculated UTXO status
func CalculateUtxoStatus(spendingData *spend.SpendingData, coinbaseSpendingHeight uint32, blockHeight uint32) Status {
	status := Status_OK

	if spendingData != nil {
		status = Status_SPENT
	} else if coinbaseSpendingHeight > 0 && coinbaseSpendingHeight > blockHeight {
		status = Status_IMMATURE
	}

	return status
}

// CalculateUtxoStatus2 is a simplified version of CalculateUtxoStatus that only considers
// the spending state of a UTXO, ignoring coinbase maturity.
func CalculateUtxoStatus2(spendingData *spend.SpendingData) Status {
	status := Status_OK

	if spendingData != nil {
		status = Status_SPENT
	}

	return status
}

// GetFeesAndUtxoHashes calculates the total fees and generates UTXO hashes for a transaction.
// Returns an error if the transaction is not properly extended with input values.
//
// Parameters:
//   - ctx: Context for cancellation
//   - tx: The transaction to analyze
//   - blockHeight: Current block height
//
// Returns:
//   - uint64: Total transaction fees
//   - []*chainhash.Hash: UTXO hashes for each output
//   - error: Any error encountered during processing
func GetFeesAndUtxoHashes(ctx context.Context, tx *bt.Tx, blockHeight uint32) (uint64, []*chainhash.Hash, error) {
	if !tx.IsExtended() && !tx.IsCoinbase() {
		return 0, nil, errors.NewProcessingError("tx is not extended")
	}

	var fees uint64

	hashes := make([]chainhash.Hash, len(tx.Outputs))
	utxoHashes := make([]*chainhash.Hash, len(tx.Outputs))

	if !tx.IsCoinbase() {
		for _, input := range tx.Inputs {
			fees += input.PreviousTxSatoshis
		}
	}

	txid := tx.TxIDChainHash()

	scratch := make([]byte, 0, utxoPreimageScratchCap)
	for i, output := range tx.Outputs {
		select {
		case <-ctx.Done():
			return fees, utxoHashes, errors.NewProcessingError("[GetFeesAndUtxoHashes] timeout - managed to prepare %d of %d", i, len(tx.Outputs))
		default:
			if !tx.IsCoinbase() {
				fees -= output.Satoshis
			}

			iUint32, err := safeconversion.IntToUint32(i)
			if err != nil {
				return 0, nil, errors.NewProcessingError("failed to convert i", err)
			}

			h, s, utxoErr := util.UTXOHashInto(scratch, txid, iUint32, output.LockingScript, output.Satoshis)
			if utxoErr != nil {
				return 0, nil, errors.NewProcessingError("error getting output utxo hash: %s", utxoErr)
			}
			scratch = s
			hashes[i] = h
			utxoHashes[i] = &hashes[i]
		}
	}

	return fees, utxoHashes, nil
}

// GetUtxoHashes returns the UTXO hashes for the outputs of a transaction.
// If a txHash is provided, it will be used instead of calculating the transaction's hash.
//
// Parameters:
//   - tx: The transaction to analyze
//   - txHash: Optional pre-calculated transaction hash to use instead of computing one
//
// Returns:
//   - []*chainhash.Hash: Array of UTXO hashes, one for each output
//   - error: Any error encountered during processing
func GetUtxoHashes(tx *bt.Tx, txHash ...*chainhash.Hash) ([]*chainhash.Hash, error) {
	var txChainHash *chainhash.Hash
	if len(txHash) > 0 {
		txChainHash = txHash[0]
	} else {
		txChainHash = tx.TxIDChainHash()
	}

	hashes := make([]chainhash.Hash, len(tx.Outputs))
	utxoHashes := make([]*chainhash.Hash, len(tx.Outputs))

	scratch := make([]byte, 0, utxoPreimageScratchCap)
	for i, output := range tx.Outputs {
		if output != nil {
			iUint32, err := safeconversion.IntToUint32(i)
			if err != nil {
				return nil, errors.NewProcessingError("failed to convert i", err)
			}

			h, s, utxoErr := util.UTXOHashInto(scratch, txChainHash, iUint32, output.LockingScript, output.Satoshis)
			if utxoErr != nil {
				return nil, errors.NewProcessingError("error getting output utxo hash: %s", utxoErr)
			}
			scratch = s
			hashes[i] = h
			utxoHashes[i] = &hashes[i]
		}
	}

	return utxoHashes, nil
}

// maxScriptSizeBeforeGenesis is the consensus locking-script size cap that
// applied before the Genesis upgrade: a locking script longer than this was
// provably unspendable pre-Genesis. Mirrors bitcoin-sv
// src/consensus/consensus.h MAX_SCRIPT_SIZE_BEFORE_GENESIS (10000 bytes).
// Genesis removed the cap, so this gates UTXO-set membership pre-Genesis only.
const maxScriptSizeBeforeGenesis = 10000

// ShouldStoreOutputAsUTXO determines if a transaction output should be stored as a UTXO.
//
// It mirrors SV Node's era-aware CScript::IsUnspendable (bitcoin-sv
// src/script/script.h): an output is kept unless it is provably unspendable.
// The era is keyed to the output's creation (mining) height, blockHeight,
// compared against the network-specific genesisActivationHeight — matching SV
// Node's add-time UTXO-set gate (coins.cpp AddCoin, which evaluates
// IsUnspendable(coin.GetHeight() >= genesisActivationHeight) once at insertion;
// there is no spend-time re-check). Callers pass
// settings.ChainCfgParams.GenesisActivationHeight, the same per-network source
// TxValidator uses; do NOT use the chaincfg package global, which is hardcoded
// to mainnet and never synced for other networks.
//
//   - post-Genesis (blockHeight >= genesisActivationHeight): only OP_FALSE
//     OP_RETURN is provably unspendable. Genesis restored OP_RETURN (it no
//     longer unconditionally fails execution), so a bare OP_RETURN output can be
//     spendable and MUST be retained — dropping it would orphan a later spend.
//   - pre-Genesis: bare OP_RETURN, OP_FALSE OP_RETURN, and locking scripts
//     longer than maxScriptSizeBeforeGenesis are all provably unspendable.
//
// The rule is value-agnostic, exactly like SV Node's IsUnspendable: the output's
// satoshi value plays no role. A value-bearing but provably-unspendable output
// (e.g. an OP_FALSE OP_RETURN carrying satoshis) is burned — those satoshis can
// never be spent — and is excluded from the set, so Teranode's UTXO set matches
// SV Node's on every network.
func ShouldStoreOutputAsUTXO(output *bt.Output, blockHeight uint32, genesisActivationHeight uint32) bool {
	var b []byte
	if output.LockingScript != nil {
		b = *output.LockingScript
	}

	return ShouldStoreScriptAsUTXO(b, blockHeight, genesisActivationHeight)
}

// ShouldStoreScriptAsUTXO is ShouldStoreOutputAsUTXO for an output's locking script bytes, for a
// caller that holds the script without an Output to put it in.
func ShouldStoreScriptAsUTXO(b []byte, blockHeight uint32, genesisActivationHeight uint32) bool {
	// a nil/empty locking script matches no unspendable form, so it is stored

	// OP_FALSE OP_RETURN is provably unspendable in every era.
	opFalseOpReturn := len(b) > 1 && b[0] == bscript.OpFALSE && b[1] == bscript.OpRETURN
	if opFalseOpReturn {
		return false
	}

	if blockHeight >= genesisActivationHeight {
		// post-Genesis: bare OP_RETURN is no longer provably unspendable, and
		// there is no oversized-script unspendability — store everything else.
		return true
	}

	// pre-Genesis: bare OP_RETURN and oversized locking scripts are also
	// provably unspendable.
	opReturn := len(b) > 0 && b[0] == bscript.OpRETURN
	oversized := len(b) > maxScriptSizeBeforeGenesis

	return !(opReturn || oversized)
}

// HasNoSpendableOutputs reports whether the transaction has no spendable outputs
// - i.e. every output is provably unspendable per the era-aware, value-agnostic
// ShouldStoreOutputAsUTXO rule (OP_FALSE OP_RETURN in any era; also bare OP_RETURN
// and oversized scripts pre-Genesis). Such a transaction can never be spent, so it
// never becomes "all spent". Coinbase transactions always have a spendable output
// and return false, as do transactions with no outputs. A nil output slot is treated
// as not spendable, consistent with how the stores skip nil outputs when recording
// UTXOs. blockHeight is the output creation height and genesisActivationHeight the
// per-network Genesis height (settings.ChainCfgParams.GenesisActivationHeight), both
// passed straight through to ShouldStoreOutputAsUTXO.
func HasNoSpendableOutputs(tx *bt.Tx, isCoinbase bool, blockHeight uint32, genesisActivationHeight uint32) bool {
	if isCoinbase || len(tx.Outputs) == 0 {
		return false
	}

	for _, output := range tx.Outputs {
		if output != nil && ShouldStoreOutputAsUTXO(output, blockHeight, genesisActivationHeight) {
			return false
		}
	}

	return true
}

// GetSpends creates Spend objects for all inputs of a transaction.
// Each Spend represents a UTXO being consumed by the transaction.
//
// Parameters:
//   - tx: The transaction to analyze for input spending
//
// Returns:
//   - []*Spend: Array of Spend objects, one for each transaction input
//   - error: Any error encountered during processing
func GetSpends(tx *bt.Tx) (spends []*Spend, err error) {
	var (
		txIDChainHash = tx.TxIDChainHash()
		hash          *chainhash.Hash
	)

	spends = make([]*Spend, 0, len(tx.Inputs))

	for i, input := range tx.Inputs {
		hash, err = util.UTXOHashFromInput(input)
		if err != nil {
			return nil, errors.NewProcessingError("error getting input utxo hash", err)
		}

		// v.logger.Debugf("spending utxo %s:%d -> %s", input.PreviousTxIDChainHash().String(), input.PreviousTxOutIndex, hash.String())
		spends = append(spends, &Spend{
			TxID:         input.PreviousTxIDChainHash(),
			Vout:         input.PreviousTxOutIndex,
			UTXOHash:     hash,
			SpendingData: spend.NewSpendingData(txIDChainHash, i), // Use the current index as the Vin
		})
	}

	return spends, nil
}

// GetSpendsOutpointOnly creates Spend objects addressed solely by outpoint (parent txid + vout),
// without computing the per-input UTXO hash. Used by the below-checkpoint outpoint-only fast path
// where the integrity checksum is intentionally skipped (spec §3.2 Seam 1). UTXOHash is set to a
// non-nil pointer to the zero hash so existing store dereferences (spend.UTXOHash[:]) never panic;
// the store must skip the hash comparison via IgnoreFlags.SkipUTXOHashCheck or Spend.OutpointOnly,
// which every spend built here carries, never on the zero hash alone.
func GetSpendsOutpointOnly(tx *bt.Tx) ([]*Spend, error) {
	txIDChainHash := tx.TxIDChainHash()
	spends := make([]*Spend, 0, len(tx.Inputs))

	for i, input := range tx.Inputs {
		spends = append(spends, &Spend{
			TxID:         input.PreviousTxIDChainHash(),
			Vout:         input.PreviousTxOutIndex,
			UTXOHash:     &chainhash.Hash{},
			SpendingData: spend.NewSpendingData(txIDChainHash, i),
			OutpointOnly: true,
		})
	}

	return spends, nil
}

// inputSpends is the spends of every input of tx, built from what tx carries. An extended
// transaction gives each spend its UTXO hash. One stored without its parents' outputs, as a
// below-checkpoint outpoint-only create stores it, gives spends addressed by outpoint alone, which
// a store authorises by the spender.
func inputSpends(tx *bt.Tx) ([]*Spend, error) {
	if tx.IsExtended() || tx.IsCoinbase() {
		return GetSpends(tx)
	}

	return GetSpendsOutpointOnly(tx)
}
