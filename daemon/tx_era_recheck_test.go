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
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/validator"
	"github.com/bsv-blockchain/teranode/settings"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	utxosql "github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/require"
)

// storeFault is how faultyStore answers the read of a record.
type storeFault int

const (
	// faultRead fails the read, as a missing external blob does.
	faultRead storeFault = iota + 1
	// faultNoBody answers without a body.
	faultNoBody
	// faultOtherBody answers with another transaction's body, as a fallback to outputs alone can.
	faultOtherBody
)

// faultyStore answers the reads of the records in fail with their fault, and passes everything
// else to the store.
type faultyStore struct {
	utxo.Store
	fail map[chainhash.Hash]storeFault
}

func (s *faultyStore) BatchDecorate(ctx context.Context, items []*utxo.UnresolvedMetaData, f ...fields.FieldName) error {
	if err := s.Store.BatchDecorate(ctx, items, f...); err != nil {
		return err
	}

	for _, item := range items {
		switch s.fail[item.Hash] {
		case faultRead:
			item.Data, item.Err = nil, errors.NewStorageError("external blob missing")
		case faultNoBody:
			if item.Data != nil {
				item.Data.Tx = nil
			}
		case faultOtherBody:
			if item.Data != nil {
				item.Data.Tx = bt.NewTx()
			}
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
		storeFaults map[string]storeFault
		validator   validator.TxValidatorI
	}{
		{name: "valid, parent mined", parents: []storedTx{{parent, 50}}, tx: child(0), at: 200},
		{name: "valid, parent unmined", parents: []storedTx{{parent, 0}}, tx: child(0), at: 200},
		{name: "broken signature", parents: []storedTx{{parent, 50}}, tx: brokenSignature, at: 200, wantVerdict: "signature"},
		{name: "not in the store", parents: []storedTx{{parent, 50}}, tx: child(0), missing: true, at: 200, wantVerdict: "no such transaction"},
		{name: "parent not in the store", tx: child(0), at: 200, wantVerdict: "TX_MISSING_PARENT"},
		{name: "not final at the height", parents: []storedTx{{parent, 50}}, tx: nonFinal, at: 200, wantVerdict: "not final"},
		{name: "final once the height is reached", parents: []storedTx{{parent, 50}}, tx: nonFinal, at: 251},
		{name: "spends a coinbase not yet mature", parents: []storedTx{{coinbase, 150}}, tx: spendsCoinbase, at: 200, wantVerdict: "not yet mature"},
		{name: "spends a mature coinbase", parents: []storedTx{{coinbase, 150}}, tx: spendsCoinbase, at: 150 + uint32(params.CoinbaseMaturity)},
		{name: "the parent's height decides: P2SH created before Genesis", parents: []storedTx{{p2shParent, genesis - 1}}, tx: p2shSpend, at: genesis + 1, wantVerdict: "false"},
		{name: "the parent's height decides: P2SH output not yet mined", parents: []storedTx{{p2shParent, 0}}, tx: p2shSpend, at: genesis + 1},
		{name: "a body whose read fails is a fault", parents: []storedTx{{parent, 50}}, tx: child(0), at: 200, storeFaults: map[string]storeFault{child(0).TxID(): faultRead}, wantFault: true},
		{name: "a record without its body is a fault", parents: []storedTx{{parent, 50}}, tx: child(0), at: 200, storeFaults: map[string]storeFault{child(0).TxID(): faultNoBody}, wantFault: true},
		{name: "a body that is another transaction's is a fault", parents: []storedTx{{parent, 50}}, tx: child(0), at: 200, storeFaults: map[string]storeFault{child(0).TxID(): faultOtherBody}, wantFault: true},
		{name: "a parent whose read fails is a fault", parents: []storedTx{{parent, 50}}, tx: child(0), at: 200, storeFaults: map[string]storeFault{parent.TxID(): faultRead}, wantFault: true},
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

			fail := map[chainhash.Hash]storeFault{}
			for txid, fault := range tt.storeFaults {
				hash, err := chainhash.NewHashFromStr(txid)
				require.NoError(t, err)

				fail[*hash] = fault
			}

			r := newTestRechecker(appSettings, &faultyStore{Store: store, fail: fail}, nil)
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

	t.Run("a batch: one verdict per transaction, in order, whatever the groups it is read in", func(t *testing.T) {
		valid := child(0)
		store := newRecheckStore(t, appSettings, 200, storedTx{parent, 50}, storedTx{tx: valid}, storedTx{tx: brokenSignature})
		missing := chainhash.HashH([]byte("not stored"))

		for _, readBytes := range []int{txEraRecheckReadBytes, 1} {
			r := newTestRechecker(appSettings, store, nil)
			r.readBytes = readBytes

			verdicts, err := r.recheck(context.Background(),
				[]chainhash.Hash{*brokenSignature.TxIDChainHash(), missing, *valid.TxIDChainHash()}, blockassembly.TxRecheckAt{Height: 200})
			require.NoError(t, err)
			require.Len(t, verdicts, 3)
			require.Error(t, verdicts[0])
			require.True(t, errors.Is(verdicts[1], errors.ErrTxNotFound))
			require.NoError(t, verdicts[2])
		}

		require.NotNil(t, newTxEraRechecker(logger, appSettings, store, nil))
	})

	t.Run("a body is read without its parent outputs, and its bytes with them", func(t *testing.T) {
		store := newRecheckStore(t, appSettings, 200, storedTx{parent, 50}, storedTx{tx: child(0)})

		verdicts := make([]error, 1)
		txs, read, err := readTxsToRecheck(context.Background(), store, []chainhash.Hash{*child(0).TxIDChainHash()}, verdicts)
		require.NoError(t, err)
		require.NoError(t, verdicts[0])
		require.Equal(t, extendedSize(child(0)), read)
		require.Greater(t, read, child(0).Size(), "the store's body carries its parents' scripts")
		require.Nil(t, txs[0].Inputs[0].PreviousTxScript, "the copy carries none; ApplyParentOutputs sets them")
		require.Equal(t, child(0).TxID(), txs[0].TxID())
	})

	t.Run("a network the script engine does not know has no rechecker", func(t *testing.T) {
		unknown := *params
		unknown.Name = "no-such-network"

		other := *appSettings
		other.ChainCfgParams = &unknown

		require.Nil(t, newTxEraRechecker(logger, &other, nil, nil))
	})
}

// newTestRechecker is the rechecker newTxEraRechecker returns, on store and chain, with two workers.
func newTestRechecker(tSettings *settings.Settings, store utxo.Store, chain chainMedianTimes) *eraRechecker {
	return &eraRechecker{
		tSettings:   tSettings,
		utxoStore:   store,
		chain:       chain,
		txValidator: validator.NewTxValidator(ulogger.TestLogger{}, tSettings),
		workers:     2,
		readBytes:   txEraRecheckReadBytes,
	}
}

// TestNextRecheckGroup pins how many transactions a group reads after one read so many bytes.
func TestNextRecheckGroup(t *testing.T) {
	require.Equal(t, txEraRecheckMaxGroup, nextRecheckGroup(8*250, 8, txEraRecheckReadBytes), "small transactions: the most")
	require.Equal(t, 4, nextRecheckGroup(8*(16<<20), 8, txEraRecheckReadBytes), "16 MiB each: four in 64 MiB")
	require.Equal(t, 1, nextRecheckGroup(1<<30, 1, txEraRecheckReadBytes), "one larger than the budget: alone")
	require.Equal(t, txEraRecheckMaxGroup, nextRecheckGroup(0, 0, txEraRecheckReadBytes), "nothing read")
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

// chainBlocks builds n blocks on parentHash, the first at height first, 600 seconds apart plus skew.
func chainBlocks(t *testing.T, parentHash *chainhash.Hash, first uint32, n int, skew uint32) []*model.Block {
	t.Helper()

	coinbase, err := bt.NewTxFromString(model.CoinbaseHex)
	require.NoError(t, err)

	tree, err := subtree.NewTreeByLeafCount(4)
	require.NoError(t, err)
	require.NoError(t, tree.AddNode(*coinbase.TxIDChainHash(), 0, 0))

	nBits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	blocks := make([]*model.Block, 0, n)
	prev := parentHash

	for i := range n {
		block := &model.Block{
			Header: &model.BlockHeader{
				Version:        1,
				Timestamp:      1_600_000_000 + 600*(first+uint32(i)) + skew, //nolint:gosec // test sizes are small
				Nonce:          2573394689,
				HashPrevBlock:  prev,
				HashMerkleRoot: tree.RootHash(),
				Bits:           *nBits,
			},
			CoinbaseTx:       coinbase,
			TransactionCount: 1,
			Subtrees:         []*chainhash.Hash{tree.RootHash()},
		}

		blocks = append(blocks, block)
		prev = block.Hash()
	}

	return blocks
}

// chainReads is the blockchain client, counting its median time reads and, when truncate is set,
// answering one fewer than asked.
type chainReads struct {
	chainMedianTimes
	reads    int
	truncate bool
}

func (c *chainReads) GetMedianTimePastForHeights(ctx context.Context, heights []uint32) ([]uint32, error) {
	c.reads++

	mtps, err := c.chainMedianTimes.GetMedianTimePastForHeights(ctx, heights)
	if c.truncate && len(mtps) > 0 {
		mtps = mtps[:len(mtps)-1]
	}

	return mtps, err
}

// TestTxEraRecheckerBIP68 pins the relative locks the recheck checks, as the validator does for a
// block: from CSV until Genesis, against coin times read from the tip's own chain, with an unmined
// parent in the same block; a coin time it cannot read is a fault, not a verdict.
func TestTxEraRecheckerBIP68(t *testing.T) {
	ctx := context.Background()

	bip68Settings := func(csv, genesis uint32) *settings.Settings {
		s := *settings.NewSettings()
		params := *s.ChainCfgParams
		params.CSVHeight, params.GenesisActivationHeight = csv, genesis
		s.ChainCfgParams = &params

		return &s
	}
	tSettings := bip68Settings(1, 10_000)

	// chain A, heights 1 to 70, is the main chain; chain B leaves it after 20
	chainA := chainBlocks(t, tSettings.ChainCfgParams.GenesisHash, 1, 70, 0)
	chainB := chainBlocks(t, chainA[19].Hash(), 21, 20, 7_200)

	blockStore, err := blockchainsql.New(ulogger.TestLogger{}, mustParseURL(t, "sqlitememory:///"+t.Name()), tSettings)
	require.NoError(t, err)

	for _, block := range append(append([]*model.Block(nil), chainA...), chainB...) {
		_, _, err = blockStore.StoreBlock(ctx, block, "")
		require.NoError(t, err)
	}

	client, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockStore, nil, nil)
	require.NoError(t, err)

	medianTime := func(height uint32) uint32 {
		mtps, mErr := client.GetMedianTimePastForHeights(ctx, []uint32{height})
		require.NoError(t, mErr)

		return mtps[0]
	}

	privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("TX_ERA_RECHECKER_BIP68_KEY_32B!!"))

	coinbase := transactions.Create(t,
		transactions.WithCoinbaseData(1, "tx-era-recheck-bip68"),
		transactions.WithP2PKHOutputs(1, 100_000_000, publicKey),
	)
	parent := transactions.Create(t,
		transactions.WithInput(coinbase, 0, privateKey),
		transactions.WithP2PKHOutputs(1, 99_000_000, publicKey),
	)

	spend := func(version, sequence uint32) *bt.Tx {
		tx := transactions.Create(t, transactions.WithInput(parent, 0, privateKey), transactions.WithP2PKHOutputs(1, 98_000_000, publicKey))
		tx.Version = version
		tx.Inputs[0].SequenceNumber = sequence
		require.NoError(t, tx.FillAllInputs(ctx, &unlocker.Getter{PrivateKey: privateKey}))

		return tx
	}

	const typeFlag, disableFlag = uint32(1) << 22, uint32(1) << 31

	tests := []struct {
		name string
		// minedAt is the parent's height, 0 when unmined; at the block checked; onB that the tip is
		// chain B's.
		minedAt  uint32
		tx       *bt.Tx
		at       uint32
		settings *settings.Settings
		onB      bool
		nilChain bool
		truncate bool
		// want is "" for valid, "refused" for a verdict, "fault" for a processing-error verdict,
		// "error" for a failed batch.
		want      string
		wantReads int
	}{
		{name: "height lock, one block early", minedAt: 50, tx: spend(2, 10), at: 59, want: "refused", wantReads: 1},
		{name: "height lock, met", minedAt: 50, tx: spend(2, 10), at: 60, wantReads: 1},
		{name: "unmined parent, no lock: in the same block", tx: spend(2, 0), at: 60},
		{name: "unmined parent, one block lock", tx: spend(2, 1), at: 60, want: "refused"},
		{name: "time lock, early", minedAt: 50, tx: spend(2, typeFlag|5), at: 54, want: "refused", wantReads: 1},
		{name: "time lock, met", minedAt: 50, tx: spend(2, typeFlag|5), at: 55, wantReads: 1},
		{name: "lock disabled", minedAt: 50, tx: spend(2, disableFlag|10), at: 51, wantReads: 1},
		{name: "version 1 has no relative lock", minedAt: 50, tx: spend(1, 10), at: 51, wantReads: 1},
		{name: "before CSV: not checked", minedAt: 50, tx: spend(2, 10), at: 51, settings: bip68Settings(100, 10_000)},
		{name: "from Genesis: not checked", minedAt: 50, tx: spend(2, 10), at: 51, settings: bip68Settings(1, 51)},
		{name: "no median time for the parent's height: a fault", minedAt: 5, tx: spend(2, 1), at: 60, want: "fault", wantReads: 1},
		{name: "a tip off the main chain fails the batch", minedAt: 15, tx: spend(2, 1), at: 40, onB: true, want: "error", wantReads: 1},
		{name: "no blockchain client fails the batch", minedAt: 50, tx: spend(2, 10), at: 60, nilChain: true, want: "error"},
		{name: "a short answer fails the batch", minedAt: 50, tx: spend(2, 10), at: 60, truncate: true, want: "error", wantReads: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rowSettings := tSettings
			if tt.settings != nil {
				rowSettings = tt.settings
			}

			store := newRecheckStore(t, rowSettings, tt.at, storedTx{parent, tt.minedAt}, storedTx{tx: tt.tx})

			tip := chainA[tt.at-2].Hash()
			if tt.onB {
				tip = chainB[tt.at-22].Hash()
			}

			reads := &chainReads{chainMedianTimes: client, truncate: tt.truncate}

			r := newTestRechecker(rowSettings, store, reads)
			if tt.nilChain {
				r.chain = nil
			}

			verdicts, err := r.recheck(ctx, []chainhash.Hash{*tt.tx.TxIDChainHash()},
				blockassembly.TxRecheckAt{Height: tt.at, ParentMedianTime: medianTime(tt.at), TipHash: *tip})
			require.Equal(t, tt.wantReads, reads.reads, "median time reads")

			if tt.want == "error" {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)

			switch tt.want {
			case "refused":
				require.Error(t, verdicts[0])
				require.False(t, errors.Is(verdicts[0], errors.ErrProcessing), "%v", verdicts[0])
			case "fault":
				require.True(t, errors.Is(verdicts[0], errors.ErrProcessing), "%v", verdicts[0])
			default:
				require.NoError(t, verdicts[0])
			}
		})
	}
}
