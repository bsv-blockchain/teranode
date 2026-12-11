package daemon

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-bt/v2/unlocker"
	bec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	crypto "github.com/bsv-blockchain/go-sdk/primitives/hash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/services/validator"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	utxosql "github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/require"
)

// faultyStore fails the reads of the records in fail, as a missing external blob does, and
// passes everything else to the store.
type faultyStore struct {
	utxo.Store
	fail map[chainhash.Hash]bool
}

func (s *faultyStore) BatchDecorate(ctx context.Context, items []*utxo.UnresolvedMetaData, f ...fields.FieldName) error {
	if err := s.Store.BatchDecorate(ctx, items, f...); err != nil {
		return err
	}

	for _, item := range items {
		if s.fail[item.Hash] {
			item.Data, item.Err = nil, errors.NewStorageError("external blob missing")
		}
	}

	return nil
}

// faultyValidator is the real TxValidator, with ValidateTransaction answering err.
type faultyValidator struct {
	validator.TxValidatorI
	err error
}

func (v faultyValidator) ValidateTransaction(*bt.Tx, uint32, []uint32, *validator.Options) error {
	return v.err
}

// fixedMedianTimes answers every height with its own value times 600.
type fixedMedianTimes struct{ calls int }

func (m *fixedMedianTimes) GetMedianTimePastForHeights(_ context.Context, heights []uint32) ([]uint32, error) {
	m.calls++

	out := make([]uint32, len(heights))
	for i, h := range heights {
		out[i] = 1_600_000_000 + h*600
	}

	return out, nil
}

type storedTx struct {
	tx *bt.Tx
	// minedAt is the height of the block holding it, 0 when unmined.
	minedAt uint32
}

// newRecheckStore is a sqlitememory store whose tip is at-1, holding txs.
func newRecheckStore(t *testing.T, appSettings *settings.Settings, at uint32, txs ...storedTx) *utxosql.Store {
	t.Helper()

	ctx := context.Background()

	store, err := utxosql.New(ctx, ulogger.TestLogger{}, appSettings, mustParseURL(t, "sqlitememory:///"+t.Name()))
	require.NoError(t, err)
	require.NoError(t, store.SetBlockState(at-1, 1_700_000_000))

	for _, s := range txs {
		var opts []utxo.CreateOption
		if s.minedAt != 0 {
			opts = append(opts, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: s.minedAt, BlockHeight: s.minedAt, OnLongestChain: true}))
		}

		_, err = store.Create(ctx, s.tx, max(s.minedAt, at-1), opts...)
		require.NoError(t, err)
	}

	return store
}

// TestTxEraRechecker pins block assembly's recheck of stored, unmined transactions: script and
// policy, coinbase maturity, finality and BIP68 at the block given, the parent's own height
// deciding the script rules, and a fault kept apart from a verdict.
func TestTxEraRechecker(t *testing.T) {
	logger := ulogger.TestLogger{}
	appSettings := settings.NewSettings()
	params := appSettings.ChainCfgParams
	genesis := params.GenesisActivationHeight

	privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("TX_ERA_RECHECKER_DETERMINISTIC_KEY"))

	coinbase := transactions.Create(t,
		transactions.WithCoinbaseData(1, "tx-era-recheck"),
		transactions.WithP2PKHOutputs(1, 100_000_000, publicKey),
	)

	parent := transactions.Create(t,
		transactions.WithInput(coinbase, 0, privateKey),
		transactions.WithP2PKHOutputs(2, 49_000_000, publicKey),
	)

	child := func(vout uint32) *bt.Tx {
		return transactions.Create(t,
			transactions.WithInput(parent, vout, privateKey),
			transactions.WithP2PKHOutputs(1, 48_000_000, publicKey),
		)
	}

	brokenSignature := child(1)
	script := *brokenSignature.Inputs[0].UnlockingScript
	script[5] ^= 0xff
	brokenSignature.Inputs[0].UnlockingScript = &script

	// Not final below its lock height: a non-final sequence makes nLockTime count.
	nonFinal := child(0)
	nonFinal.LockTime = 250
	nonFinal.Inputs[0].SequenceNumber = 0xfffffffe
	require.NoError(t, nonFinal.FillAllInputs(context.Background(), &unlocker.Getter{PrivateKey: privateKey}))

	spendsCoinbase := transactions.Create(t,
		transactions.WithInput(coinbase, 0, privateKey),
		transactions.WithP2PKHOutputs(1, 99_000_000, publicKey),
	)

	// A P2SH output whose redeem script fails when run. Created before Genesis it is P2SH, so the
	// redeem script runs and the spend fails; created after, it is a plain hash check and passes.
	redeem := bscript.NewFromBytes([]byte{bscript.Op0})
	p2sh := &bscript.Script{}
	require.NoError(t, p2sh.AppendOpcodes(bscript.OpHASH160))
	require.NoError(t, p2sh.AppendPushData(crypto.Hash160(*redeem)))
	require.NoError(t, p2sh.AppendOpcodes(bscript.OpEQUAL))

	p2shParent := transactions.Create(t,
		transactions.WithInput(coinbase, 0, privateKey),
		transactions.WithOutput(99_000_000, p2sh),
	)

	p2shSpend := bt.NewTx()
	require.NoError(t, p2shSpend.From(p2shParent.TxID(), 0, p2sh.String(), 99_000_000))

	unlocking := &bscript.Script{}
	require.NoError(t, unlocking.AppendPushData(*redeem))
	p2shSpend.Inputs[0].UnlockingScript = unlocking
	require.NoError(t, p2shSpend.PayToAddress(mustAddress(t, publicKey), 98_000_000))

	tests := []struct {
		name    string
		parents []storedTx
		tx      *bt.Tx
		missing bool
		at      uint32
		// wantVerdict is part of the verdict; wantFault that the verdict is a processing error;
		// wantErr part of the error, when the check of the batch fails.
		wantVerdict string
		wantFault   bool
		wantErr     string
		cancelled   bool
		failRead    []chainhash.Hash
		validator   validator.TxValidatorI
	}{
		{name: "valid, parent mined", parents: []storedTx{{parent, 50}}, tx: child(0), at: 200},
		{name: "valid, parent unmined", parents: []storedTx{{parent, 0}}, tx: child(0), at: 200},
		{name: "broken signature", parents: []storedTx{{parent, 50}}, tx: brokenSignature, at: 200, wantVerdict: "signature"},
		{name: "not in the store", parents: []storedTx{{parent, 50}}, tx: child(0), missing: true, at: 200, wantVerdict: "no transaction body"},
		{name: "parent not in the store", tx: child(0), at: 200, wantVerdict: "TX_MISSING_PARENT"},
		{name: "not final at the height", parents: []storedTx{{parent, 50}}, tx: nonFinal, at: 200, wantVerdict: "not final"},
		{name: "final once the height is reached", parents: []storedTx{{parent, 50}}, tx: nonFinal, at: 251},
		{name: "spends a coinbase not yet mature", parents: []storedTx{{coinbase, 150}}, tx: spendsCoinbase, at: 200, wantVerdict: "not yet mature"},
		{name: "spends a mature coinbase", parents: []storedTx{{coinbase, 150}}, tx: spendsCoinbase, at: 150 + uint32(params.CoinbaseMaturity)},
		{name: "the parent's height decides: P2SH created before Genesis", parents: []storedTx{{p2shParent, genesis - 1}}, tx: p2shSpend, at: genesis + 1, wantVerdict: "false"},
		{name: "the parent's height decides: P2SH output not yet mined", parents: []storedTx{{p2shParent, 0}}, tx: p2shSpend, at: genesis + 1},
		{name: "a body whose read fails is a fault", parents: []storedTx{{parent, 50}}, tx: child(0), at: 200, failRead: []chainhash.Hash{*child(0).TxIDChainHash()}, wantFault: true},
		{name: "a parent whose read fails is a fault", parents: []storedTx{{parent, 50}}, tx: child(0), at: 200, failRead: []chainhash.Hash{*parent.TxIDChainHash()}, wantFault: true},
		{name: "a node fault in the script check is a fault", parents: []storedTx{{parent, 50}}, tx: child(0), at: 200, validator: faultyValidator{err: errors.NewProcessingError("bdk exception")}, wantFault: true},
		{name: "an invalid argument in the script check is a fault", parents: []storedTx{{parent, 50}}, tx: child(0), at: 200, validator: faultyValidator{err: errors.NewInvalidArgumentError("height")}, wantFault: true},
		{name: "a failing store is an error, not a verdict", parents: []storedTx{{parent, 50}}, tx: child(0), at: 200, cancelled: true, wantErr: "context canceled"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			stored := tt.parents
			if !tt.missing {
				stored = append(append([]storedTx(nil), stored...), storedTx{tx: tt.tx})
			}

			store := newRecheckStore(t, appSettings, tt.at, stored...)

			fail := map[chainhash.Hash]bool{}
			for _, hash := range tt.failRead {
				fail[hash] = true
			}

			r := &eraRechecker{tSettings: appSettings, utxoStore: &faultyStore{Store: store, fail: fail}, txValidator: validator.NewTxValidator(logger, appSettings), workers: 2}
			if tt.validator != nil {
				r.txValidator = tt.validator
			}

			if tt.cancelled {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}

			verdicts, err := r.recheck(ctx, []chainhash.Hash{*tt.tx.TxIDChainHash()}, blockassembly.TxRecheckAt{Height: tt.at})
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}

			require.NoError(t, err)
			require.Len(t, verdicts, 1)

			switch {
			case tt.wantFault:
				require.True(t, errors.Is(verdicts[0], errors.ErrProcessing), "%v", verdicts[0])
			case tt.wantVerdict != "":
				require.ErrorContains(t, verdicts[0], tt.wantVerdict)
				require.False(t, errors.Is(verdicts[0], errors.ErrProcessing), "%v", verdicts[0])
			default:
				require.NoError(t, verdicts[0])
			}
		})
	}

	t.Run("a batch: one verdict per transaction, in order", func(t *testing.T) {
		valid := child(0)
		store := newRecheckStore(t, appSettings, 200, storedTx{parent, 50}, storedTx{tx: valid}, storedTx{tx: brokenSignature})
		missing := chainhash.HashH([]byte("not stored"))

		verdicts, err := newTxEraRechecker(logger, appSettings, store, nil)(context.Background(),
			[]chainhash.Hash{*brokenSignature.TxIDChainHash(), missing, *valid.TxIDChainHash()}, blockassembly.TxRecheckAt{Height: 200})
		require.NoError(t, err)
		require.Len(t, verdicts, 3)
		require.Error(t, verdicts[0])
		require.True(t, errors.Is(verdicts[1], errors.ErrTxNotFound))
		require.NoError(t, verdicts[2])
	})

	t.Run("BIP68 between CSV and Genesis: the relative lock counts from the parent's height", func(t *testing.T) {
		csvParams := *params
		csvParams.CSVHeight = 1
		csvParams.GenesisActivationHeight = 10_000

		csvSettings := *appSettings
		csvSettings.ChainCfgParams = &csvParams

		// version 2, input 0 locked for 10 blocks after its parent
		locked := child(0)
		locked.Version = 2
		locked.Inputs[0].SequenceNumber = 10
		require.NoError(t, locked.FillAllInputs(context.Background(), &unlocker.Getter{PrivateKey: privateKey}))

		for _, row := range []struct {
			at    uint32
			valid bool
		}{{at: 59}, {at: 60, valid: true}} {
			store := newRecheckStore(t, &csvSettings, row.at, storedTx{parent, 50}, storedTx{tx: locked})
			mtps := &fixedMedianTimes{}

			verdicts, err := newTxEraRechecker(logger, &csvSettings, store, mtps)(context.Background(),
				[]chainhash.Hash{*locked.TxIDChainHash()}, blockassembly.TxRecheckAt{Height: row.at, ParentMedianTime: 1_700_000_000})
			require.NoError(t, err)
			require.Equal(t, 1, mtps.calls, "the parents' median times are read once")

			if row.valid {
				require.NoError(t, verdicts[0], "at %d", row.at)
			} else {
				require.Error(t, verdicts[0], "at %d", row.at)
				require.False(t, errors.Is(verdicts[0], errors.ErrProcessing), "%v", verdicts[0])
			}
		}
	})

	t.Run("a network the script engine does not know has no rechecker", func(t *testing.T) {
		unknown := *params
		unknown.Name = "no-such-network"

		other := *appSettings
		other.ChainCfgParams = &unknown

		require.Nil(t, newTxEraRechecker(logger, &other, nil, nil))
	})
}

// TestFirstVerdict pins the order a transaction's read errors are reported in: a fault on any
// input before a missing parent on another, which is a verdict and is remembered.
func TestFirstVerdict(t *testing.T) {
	missing := errors.NewTxMissingParentError("missing")
	fault := errors.NewProcessingError("read failed")

	require.NoError(t, firstVerdict(nil, nil))
	require.Equal(t, missing, firstVerdict(missing, nil))
	require.Equal(t, fault, firstVerdict(missing, fault))
	require.Equal(t, fault, firstVerdict(fault, missing))
}

func mustAddress(t *testing.T, publicKey *bec.PublicKey) string {
	address, err := bscript.NewAddressFromPublicKey(publicKey, true)
	require.NoError(t, err)

	return address.AddressString
}
