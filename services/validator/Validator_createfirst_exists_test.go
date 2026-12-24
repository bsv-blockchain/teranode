package validator

import (
	"context"
	"fmt"
	"net/url"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	bec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	teranode_aerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	testaerospike "github.com/bsv-blockchain/teranode/test/utils/aerospike"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lanereader/lanetest"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"github.com/ordishs/gocore"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// creatingExistsShim wraps a real store to script the exists-in-creating-state scenario: the combined
// create-first SpendAndCreate fails the first attempt with TX_LOCKED (so the retry loop
// re-enters) and returns ErrTxExists on the retry, while GetMeta reports the record as
// still Creating. The store rolls a creating duplicate forward inside SpendAndCreate, so
// the retry returns ErrTxExists marked utxo.MarkRolledForward with the spends when
// rollForwardComplete is set, and an unmarked ErrTxExists (the store did not complete the
// record) otherwise.
type creatingExistsShim struct {
	utxostore.Store

	childHash           chainhash.Hash
	rollForwardComplete bool
	locked              bool
	metaErr             error
	notCreating         bool
	events              *[]string

	rollForwardFlags   utxostore.IgnoreFlags
	rollForwardSkipExt bool
	combinedCalls      int
	rollForwardCalls   int
	finalizeCalls      int
	setLockedCalls     int
	setLockedValue     bool
	deleteCalls        int
	unspendCalls       int
}

func (s *creatingExistsShim) SpendAndCreate(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxostore.CreateOption) (*meta.Data, []*utxostore.Spend, error) {
	o, _ := utxostore.ParseCreateOptions(opts...)

	// Combined create-first path: attempt 0 is TX_LOCKED (drives the retry loop), attempt 1
	// finds the tentative record already present.
	s.combinedCalls++
	if s.combinedCalls == 1 {
		return nil, nil, errors.NewTxLockedError("tx locked on first attempt")
	}

	if s.notCreating {
		return nil, nil, errors.NewTxExistsError("tx exists")
	}

	if !s.rollForwardComplete {
		return nil, nil, errors.NewTxExistsError("tx exists in creating state")
	}

	// The store's roll-forward ran inside this call, under the caller's flags.
	s.rollForwardCalls++
	s.rollForwardFlags = o.IgnoreFlags
	s.rollForwardSkipExt = o.SkipExtendedInputs

	spent := make([]*utxostore.Spend, len(tx.Inputs))
	for i := range spent {
		spent[i] = &utxostore.Spend{}
	}

	return nil, spent, utxostore.MarkRolledForward(errors.NewTxExistsError("tx exists in creating state"))
}

func (s *creatingExistsShim) DeleteComplete(ctx context.Context, hash *chainhash.Hash) error {
	s.deleteCalls++
	return s.Store.DeleteComplete(ctx, hash)
}

func (s *creatingExistsShim) Unspend(ctx context.Context, spends []*utxostore.Spend, flagAsLocked ...bool) error {
	s.unspendCalls++
	return s.Store.Unspend(ctx, spends, flagAsLocked...)
}

func (s *creatingExistsShim) GetMeta(ctx context.Context, hash *chainhash.Hash, data *meta.Data) error {
	if hash != nil && *hash == s.childHash {
		if s.metaErr != nil {
			return s.metaErr
		}

		// The record exists but is still mid create-first flight.
		data.Creating = !s.notCreating
		data.Locked = s.locked

		return nil
	}

	return s.Store.GetMeta(ctx, hash, data)
}

func (s *creatingExistsShim) FinalizeTransaction(ctx context.Context, tx *bt.Tx, attempt, lease []byte) error {
	s.finalizeCalls++
	return s.Store.FinalizeTransaction(ctx, tx, attempt, attempt)
}

// SetLocked is a no-op here: the roll-forward unlocks the record, but the shim intercepts
// SpendAndCreate so the child was never actually created in the embedded store.
func (s *creatingExistsShim) SetLocked(_ context.Context, _ []chainhash.Hash, value bool) error {
	s.setLockedCalls++
	s.setLockedValue = value

	if s.events != nil {
		*s.events = append(*s.events, fmt.Sprintf("setLocked(%t)", value))
	}

	return nil
}

// newCreatingExistsValidator seeds a real sqlitememory store with a coinbase-style parent,
// wraps it in the exists-in-creating shim, and returns a Validator plus a child tx.
// It mirrors the below-checkpoint outpoint-only harness (proven to reach SpendAndCreate).
func newCreatingExistsValidator(t *testing.T, dbName string, rollForwardComplete bool) (*Validator, *bt.Tx, *creatingExistsShim) {
	t.Helper()
	tracing.SetupMockTracer()
	initPrometheusMetrics()

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.ChainCfgParams.Checkpoints = []chaincfg.Checkpoint{{Height: 1_000_000}}
	tSettings.BlockAssembly.Disabled = true // addToBlockAssembly=false → plain combined path

	utxoStoreURL, err := url.Parse("sqlitememory:///" + dbName)
	require.NoError(t, err)

	realStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)
	require.NoError(t, realStore.SetBlockHeight(500))
	require.NoError(t, realStore.SetMedianBlockTime(1700000000))

	coinbaseScript, err := bscript.NewP2PKHFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa")
	require.NoError(t, err)

	parentTx := bt.NewTx()
	coinbaseInput := &bt.Input{
		PreviousTxOutIndex: 0xffffffff,
		SequenceNumber:     0xffffffff,
		UnlockingScript:    bscript.NewFromBytes([]byte{0x00}),
	}
	require.NoError(t, coinbaseInput.PreviousTxIDAdd(new(chainhash.Hash)))
	parentTx.Inputs = append(parentTx.Inputs, coinbaseInput)
	parentTx.Outputs = append(parentTx.Outputs, &bt.Output{Satoshis: 500, LockingScript: coinbaseScript})

	_, err = realStore.Create(ctx, parentTx, 499, utxostore.WithSkipExtendedInputs(true))
	require.NoError(t, err)

	childTx := bt.NewTx()
	childInput := &bt.Input{
		PreviousTxOutIndex: 0,
		SequenceNumber:     0xfffffffe,
		UnlockingScript:    bscript.NewFromBytes([]byte{0x00}),
	}
	require.NoError(t, childInput.PreviousTxIDAdd(parentTx.TxIDChainHash()))
	childTx.Inputs = append(childTx.Inputs, childInput)
	childTx.Outputs = append(childTx.Outputs, &bt.Output{Satoshis: 400, LockingScript: coinbaseScript})

	shim := &creatingExistsShim{
		Store:               realStore,
		childHash:           *childTx.TxIDChainHash(),
		rollForwardComplete: rollForwardComplete,
	}

	v := &Validator{
		logger:      logger,
		utxoStore:   shim,
		settings:    tSettings,
		txValidator: NewTxValidator(logger, tSettings),
		stats:       gocore.NewStat("validator"),
	}

	return v, childTx, shim
}

func creatingExistsOpts() *Options {
	return &Options{
		SkipScriptValidation: true,
		SkipPolicyChecks:     true,
		OutpointOnlySpend:    true,
		IgnoreLocked:         true,
		AddTXToBlockAssembly: true,
	}
}

// TestValidate_CreateFirst_ErrTxExistsCreating: when a create-first record already exists
// in the tentative "creating" state (reached here via the TX_LOCKED retry loop), the
// validator must NOT report it as validated. It must roll the record forward first, and
// fail closed if the roll-forward re-spend cannot cover every input.
func TestValidate_CreateFirst_ErrTxExistsCreating(t *testing.T) {
	ctx := context.Background()

	t.Run("creating record the store did not roll forward is not treated as validated", func(t *testing.T) {
		v, childTx, shim := newCreatingExistsValidator(t, "creating_exists_incomplete", false)

		_, err := v.ValidateWithOptions(ctx, childTx, 500, creatingExistsOpts())

		require.Error(t, err, "a creating record whose roll-forward re-spend is incomplete must not validate")
		require.NotErrorIs(t, err, errors.ErrTxExists, "a caller that finds ErrTxExists in the chain reads the transaction as already validated")
		require.True(t, errors.IsRetryableError(err), "the record is completed or rolled back later, so a block that holds the transaction is kept for a retry: %v", err)
		require.Equal(t, 2, shim.combinedCalls, "attempt 0 (TX_LOCKED) then attempt 1 (ErrTxExists) must both run")
		require.Equal(t, 0, shim.rollForwardCalls, "the store reported no roll-forward")
		require.Equal(t, 0, shim.finalizeCalls, "an unrolled creating record must not be finalized")
		require.Equal(t, 0, shim.deleteCalls, "a record this attempt did not create is not deleted")
	})

	t.Run("complete roll-forward finalizes and validates", func(t *testing.T) {
		v, childTx, shim := newCreatingExistsValidator(t, "creating_exists_complete", true)

		md, err := v.ValidateWithOptions(ctx, childTx, 500, creatingExistsOpts())

		require.NoError(t, err, "a creating record whose inputs are fully re-spent must roll forward and validate")
		require.NotNil(t, md)
		require.False(t, md.Creating, "the returned meta must be finalized once rolled forward")
		require.False(t, md.Locked, "the returned meta must be unlocked once rolled forward")
		require.Equal(t, 1, shim.rollForwardCalls)
		require.Equal(t, 0, shim.setLockedCalls, "the roll-forward leaves the lock to the block-assembly hand-off")
	})
}

type eventBlockAssembly struct {
	events        *[]string
	stored        []chainhash.Hash
	lanePositions []uint64
	err           error
}

func (b *eventBlockAssembly) Store(_ context.Context, hash *chainhash.Hash, _, _ uint64, _ subtree.TxInpoints, _ uint32, lanePosition uint64, _ []uint64) (bool, error) {
	if b.err != nil {
		return false, b.err
	}

	b.stored = append(b.stored, *hash)
	b.lanePositions = append(b.lanePositions, lanePosition)
	*b.events = append(*b.events, "store")

	return true, nil
}

func (b *eventBlockAssembly) RemoveTx(_ context.Context, _ *chainhash.Hash) error {
	return nil
}

func withEventBlockAssembly(v *Validator, shim *creatingExistsShim) *eventBlockAssembly {
	events := make([]string, 0, 2)
	shim.events = &events
	ba := &eventBlockAssembly{events: &events}
	v.settings.BlockAssembly.Disabled = false
	v.blockAssembler = ba

	return ba
}

func TestValidate_CreateFirst_RollForwardIgnoreFlags(t *testing.T) {
	ctx := context.Background()

	for _, tc := range []struct {
		name         string
		ignoreLocked bool
		outpointOnly bool
	}{
		{"ignore locked false", false, true},
		{"ignore locked true", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, childTx, shim := newCreatingExistsValidator(t, "creating_exists_flags_"+tc.name, true)

			opts := creatingExistsOpts()
			opts.IgnoreLocked = tc.ignoreLocked
			opts.OutpointOnlySpend = tc.outpointOnly
			opts.SkipScriptValidation = true

			_, err := v.ValidateWithOptions(ctx, childTx, 500, opts)
			require.NoError(t, err)
			require.Equal(t, 1, shim.rollForwardCalls)
			require.Equal(t, tc.ignoreLocked, shim.rollForwardFlags.IgnoreLocked, "the store's SpendAndCreate options must carry the caller's IgnoreLocked")
			require.Equal(t, tc.outpointOnly, shim.rollForwardFlags.SkipUTXOHashCheck, "the roll-forward must skip the hash check only on the outpoint-only path")
			require.Equal(t, tc.outpointOnly, shim.rollForwardSkipExt, "the roll-forward must skip extended inputs only on the outpoint-only path")
		})
	}
}

func TestIgnoreSpendOptions(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   *Options
	}{
		{"plain", &Options{}},
		{"ignore locked", &Options{IgnoreLocked: true}},
		{"outpoint only", &Options{OutpointOnlySpend: true}},
		{"both", &Options{IgnoreLocked: true, OutpointOnlySpend: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, err := utxostore.ParseCreateOptions(spendIgnoreOptions(tc.in)...)
			require.NoError(t, err)
			require.Equal(t, tc.in.IgnoreLocked, o.IgnoreFlags.IgnoreLocked)
			require.Equal(t, tc.in.OutpointOnlySpend, o.IgnoreFlags.SkipUTXOHashCheck)
			require.Equal(t, tc.in.OutpointOnlySpend, o.SkipExtendedInputs)
		})
	}
}

func TestValidate_CreateFirst_RollForwardHandoff(t *testing.T) {
	ctx := context.Background()

	t.Run("rolled forward tx reaches block assembly then unlocks", func(t *testing.T) {
		v, childTx, shim := newCreatingExistsValidator(t, "creating_exists_handoff", true)
		shim.locked = true
		ba := withEventBlockAssembly(v, shim)

		md, err := v.ValidateWithOptions(ctx, childTx, 500, creatingExistsOpts())

		require.NoError(t, err)
		require.Equal(t, []chainhash.Hash{*childTx.TxIDChainHash()}, ba.stored)
		require.Equal(t, []string{"store", "setLocked(false)"}, *shim.events, "block assembly must receive the tx before the record is unlocked")
		require.False(t, md.Creating)
		require.False(t, md.Locked, "the deferred unlock clears Locked after the hand-off")
	})

	t.Run("rolled forward tx whose record cannot be read still reaches block assembly then unlocks", func(t *testing.T) {
		v, childTx, shim := newCreatingExistsValidator(t, "creating_exists_handoff_unread", true)
		shim.locked = true
		shim.metaErr = errors.NewStorageError("read boom")
		ba := withEventBlockAssembly(v, shim)

		md, err := v.ValidateWithOptions(ctx, childTx, 500, creatingExistsOpts())

		require.NoError(t, err)
		require.Equal(t, []chainhash.Hash{*childTx.TxIDChainHash()}, ba.stored)
		require.Equal(t, []string{"store", "setLocked(false)"}, *shim.events, "this call is the only one that still owes the hand-off and the unlock")
		require.False(t, md.Locked)
	})

	// The answer is built from the transaction, so the fields the record would have supplied are
	// absent. Each is a divergence an operator or a later reader could act on, so they are pinned
	// here rather than left to the comment on rolledForwardTxMeta.
	t.Run("the answer built from the transaction says what the unreadable record would have", func(t *testing.T) {
		v, childTx, shim := newCreatingExistsValidator(t, "creating_exists_handoff_fields", true)
		shim.locked = true
		shim.metaErr = errors.NewStorageError("read boom")
		v.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
		require.True(t, v.laneShadow(), "fixture: block assembly is handed the meta's lane position only at shadow")

		ba := withEventBlockAssembly(v, shim)

		md, err := v.ValidateWithOptions(ctx, childTx, 500, creatingExistsOpts())

		require.NoError(t, err)
		require.Equal(t, childTx, md.Tx, "the transaction itself is exact")
		require.NotZero(t, md.SizeInBytes, "the size is computed from the transaction, not read")

		// No lane position: block assembly is handed 0, which it counts, as for a record created
		// without one. The position is in the record; this call could not read it.
		require.Equal(t, []uint64{0}, ba.lanePositions, "block assembly is handed no lane position")
		require.Zero(t, md.LanePosition)

		// The mined state was not read.
		require.Empty(t, md.BlockIDs)
		require.Zero(t, md.UnminedSince)

		// An outpoint-only caller builds the meta without a fee, so the hand-off carries 0. The
		// record holds the fee of the attempt that created it.
		require.Zero(t, md.Fee)
	})

	t.Run("rolledForwardTxMeta locks the record it stands for, and takes the fee rule of the caller", func(t *testing.T) {
		_, childTx, _ := newCreatingExistsValidator(t, "creating_exists_handoff_meta", true)

		// The block path passes OutpointOnlySpend, so the meta is built without a fee. The real-fee
		// builder needs extended inputs, which an outpoint-only call does not have, so this is the
		// branch the block hand-off takes.
		md, err := rolledForwardTxMeta(childTx, &Options{OutpointOnlySpend: true})
		require.NoError(t, err)
		require.True(t, md.Locked, "the roll-forward leaves the record locked, and the hand-off's unlock clears it")
		require.Zero(t, md.Fee)
		require.NotZero(t, md.SizeInBytes)
	})

	t.Run("under strict lane input a rolled forward tx with no readable position still reaches block assembly then unlocks", func(t *testing.T) {
		v, childTx, shim := newCreatingExistsValidator(t, "creating_exists_handoff_strict", true)
		shim.locked = true
		v.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
		v.settings.UtxoStore.SetLaneConversionFinished(true)
		require.True(t, v.laneStrict())

		ba := withEventBlockAssembly(v, shim)

		_, readErr := v.existingTxMeta(ctx, childTx.TxIDChainHash())
		require.Error(t, readErr, "fixture: the strict read of the record is refused")

		md, err := v.ValidateWithOptions(ctx, childTx, 500, creatingExistsOpts())

		require.NoError(t, err)
		require.Equal(t, []chainhash.Hash{*childTx.TxIDChainHash()}, ba.stored)
		require.Equal(t, []string{"store", "setLocked(false)"}, *shim.events)
		require.False(t, md.Locked)
	})

	for _, tc := range []struct {
		name       string
		step       settings.LaneMigration
		wantEvents []string
		wantLocked bool
	}{
		{name: "without block assembly there is no store and no unlock", step: settings.LaneMigrationOff, wantEvents: []string{}, wantLocked: true},
		{name: "without block assembly at lanes there is no store and the record is unlocked", step: settings.LaneMigrationLanes, wantEvents: []string{"setLocked(false)"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, childTx, shim := newCreatingExistsValidator(t, "creating_exists_no_ba_"+string(tc.step), true)
			shim.locked = true
			v.settings.UtxoStore.LaneMigration = tc.step
			ba := withEventBlockAssembly(v, shim)

			opts := creatingExistsOpts()
			opts.AddTXToBlockAssembly = false

			md, err := v.ValidateWithOptions(ctx, childTx, 500, opts)

			require.NoError(t, err)
			require.Empty(t, ba.stored)
			require.Equal(t, tc.wantEvents, *shim.events)
			require.False(t, md.Creating)
			require.Equal(t, tc.wantLocked, md.Locked)
		})
	}

	t.Run("failed roll-forward neither stores nor unlocks", func(t *testing.T) {
		v, childTx, shim := newCreatingExistsValidator(t, "creating_exists_rf_fail", false)
		shim.locked = true
		ba := withEventBlockAssembly(v, shim)

		_, err := v.ValidateWithOptions(ctx, childTx, 500, creatingExistsOpts())

		require.Error(t, err)
		require.Empty(t, ba.stored, "a creating record the store did not complete must not reach block assembly")
		require.Empty(t, *shim.events)
	})

	t.Run("non creating resubmit returns early", func(t *testing.T) {
		v, childTx, shim := newCreatingExistsValidator(t, "creating_exists_resubmit", true)
		shim.locked = true
		shim.notCreating = true
		ba := withEventBlockAssembly(v, shim)

		md, err := v.ValidateWithOptions(ctx, childTx, 500, creatingExistsOpts())

		require.NoError(t, err)
		require.Empty(t, ba.stored)
		require.Empty(t, *shim.events)
		require.Equal(t, 0, shim.rollForwardCalls)
		require.True(t, md.Locked)
	})
}

// TestValidate_CreateFirst_RolledForwardShedIsNotUnwound: a record this attempt only rolled
// forward was created by another attempt, so a queue-full shed of its hand-off must leave it
// as it is (finalized, locked) for the unmined reload. Deleting it or unspending its inputs
// would undo another attempt's work.
func TestValidate_CreateFirst_RolledForwardShedIsNotUnwound(t *testing.T) {
	ctx := context.Background()

	v, childTx, shim := newCreatingExistsValidator(t, "creating_exists_shed", true)
	shim.locked = true
	ba := withEventBlockAssembly(v, shim)
	ba.err = errors.NewThresholdExceededError("block assembly queue full")

	keptBefore := testutil.ToFloat64(prometheusValidatorShedRolledForwardKept)
	unwindsBefore := testutil.ToFloat64(prometheusValidatorShedUnwindTotal)

	_, err := v.ValidateWithOptions(ctx, childTx, 500, creatingExistsOpts())

	require.Error(t, err)
	require.ErrorIs(t, err, errors.ErrThresholdExceeded, "the caller still sees the shed")
	require.Equal(t, 0, shim.deleteCalls, "a rolled-forward record must not be deleted by the shed")
	require.Equal(t, 0, shim.unspendCalls, "a rolled-forward record's inputs must not be unspent by the shed")
	require.Equal(t, 0, shim.setLockedCalls, "the record stays locked for the unmined reload")
	require.Equal(t, keptBefore+1, testutil.ToFloat64(prometheusValidatorShedRolledForwardKept))
	require.Equal(t, unwindsBefore, testutil.ToFloat64(prometheusValidatorShedUnwindTotal), "no unwind is attempted")
}

// At lanes no mined write runs to unlock a half-created record a block's transaction completes, so
// the call unlocks it and a child can spend it; below lanes the lock stays for setMined.
func TestValidate_RolledForwardInBlockLock(t *testing.T) {
	initPrometheusMetrics()
	tracing.SetupMockTracer()

	aerospikeURL, cleanup, err := testaerospike.InitAerospikeContainer()
	test.SkipIfContainerUnavailable(t, err)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cleanup() })

	aeroURL, err := url.Parse(aerospikeURL)
	require.NoError(t, err)

	privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("ROLLED_FORWARD_IN_BLOCK_KEY!!!!!"))

	for _, tc := range []struct {
		name       string
		step       settings.LaneMigration
		wantLocked bool
	}{
		{name: "lanes: unlocked, the child is accepted", step: settings.LaneMigrationLanes},
		{name: "shadow: left locked, the child is refused", step: settings.LaneMigrationShadow, wantLocked: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()

			logger := ulogger.NewErrorTestLogger(t)
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.BlockAssembly.Disabled = true
			tSettings.Validator.TxLockedMaxRetries = 1
			tSettings.UtxoStore.UseCreateFirstOrder = false
			tSettings.UtxoStore.LaneMigration = tc.step

			// The parent of P is mined by a block row, and P and its child by none.
			lanetest.Install(t, lanetest.Options{})

			store, err := teranode_aerospike.New(ctx, logger, tSettings, aeroURL)
			require.NoError(t, err)
			require.NoError(t, store.SetBlockHeight(300))
			require.NoError(t, store.SetMedianBlockTime(uint32(time.Now().Unix()))) //nolint:gosec
			store.SetLanePositionSource(tests.NewScriptedLanePositions(lanetest.UnminedPos+1, lanetest.UnminedPos+2, lanetest.UnminedPos+3, lanetest.UnminedPos+4))

			grandparent := transactions.Create(t,
				transactions.WithCoinbaseData(1, "/rolled forward in block "+string(tc.step)+"/"),
				transactions.WithP2PKHOutputs(1, 100_000, publicKey),
			)
			_, err = store.Create(ctx, grandparent, 1, utxostore.WithLanePosition(lanetest.RowPos),
				utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 1, BlockHeight: 1, OnLongestChain: true}))
			require.NoError(t, err)

			parent := transactions.Create(t,
				transactions.WithPrivateKey(privateKey),
				transactions.WithInput(grandparent, 0, privateKey),
				transactions.WithP2PKHOutputs(1, 90_000, publicKey),
			)
			child := transactions.Create(t,
				transactions.WithPrivateKey(privateKey),
				transactions.WithInput(parent, 0, privateKey),
				transactions.WithP2PKHOutputs(1, 80_000, publicKey),
			)

			_, err = store.Create(ctx, parent, 300, utxostore.WithCreating(true), utxostore.WithLocked(true), utxostore.WithLanePosition(lanetest.UnminedPos))
			require.NoError(t, err)

			built, err := New(ctx, logger, tSettings, store, nil, nil, nil, nil, nil)
			require.NoError(t, err)

			txValidator := built.(*Validator)
			txValidator.stuckFlagJudge = minedJudge(false)

			events := make([]string, 0, 1)
			blockAssembler := &eventBlockAssembly{events: &events}
			txValidator.blockAssembler = blockAssembler
			txValidator.settings.BlockAssembly.Disabled = false

			_, err = txValidator.ValidateWithOptions(ctx, parent, 301, ProcessOptions(WithInBlock(true), WithIgnoreLocked(true), WithAddTXToBlockAssembly(false)))
			require.NoError(t, err)

			got := &meta.Data{}
			require.NoError(t, store.GetMeta(ctx, parent.TxIDChainHash(), got))
			require.False(t, got.Creating, "the record is final")
			require.Equal(t, tc.wantLocked, got.Locked, "the lock of the completed record")
			require.Empty(t, blockAssembler.stored, "a block's transaction is not handed to block assembly")

			_, err = txValidator.ValidateWithOptions(ctx, child, 301, ProcessOptions())
			if tc.wantLocked {
				require.ErrorIs(t, err, errors.ErrTxLocked)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
