package netsync

import (
	"bytes"
	"context"
	"net/url"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	txmap "github.com/bsv-blockchain/go-tx-map"
	"github.com/bsv-blockchain/go-wire"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/legacy/bsvutil"
	peerpkg "github.com/bsv-blockchain/teranode/services/legacy/peer"
	"github.com/bsv-blockchain/teranode/services/validator"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/nullstore"
	utxosql "github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/expiringmap"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"github.com/stretchr/testify/require"
)

func unlockFailedErr() error {
	return errors.NewTxUnlockFailedError("[Validate] error marking tx as spendable", errors.NewProcessingError("context deadline exceeded"))
}

func newUnlockFailureStore(t *testing.T, name string) *utxosql.Store {
	t.Helper()

	storeURL, err := url.Parse("sqlitememory:///" + name)
	require.NoError(t, err)

	store, err := utxosql.New(t.Context(), ulogger.TestLogger{}, test.CreateBaseTestSettings(t), storeURL)
	require.NoError(t, err)

	return store
}

func newUnlockSyncManager(t *testing.T, validationClient *validator.MockValidator) (*SyncManager, *peerpkg.Peer) {
	t.Helper()

	peer := &peerpkg.Peer{}

	sm := &SyncManager{
		settings:         test.CreateBaseTestSettings(t),
		logger:           ulogger.TestLogger{},
		blockchainClient: &blockchain.Mock{},
		validationClient: validationClient,
		utxoStore:        &nullstore.NullStore{},
		orphanTxs:        expiringmap.New[chainhash.Hash, *orphanTxAndParents](10 * time.Minute),
		rejectedTxns:     txmap.NewSyncedMap[chainhash.Hash, struct{}](),
		requestedTxns:    expiringmap.New[chainhash.Hash, struct{}](time.Minute),
		peerStates:       txmap.NewSyncedMap[*peerpkg.Peer, *peerSyncState](),
		ctx:              t.Context(),
	}

	sm.peerStates.Set(peer, &peerSyncState{
		syncCandidate: true,
		requestQueue:  txmap.NewSyncedSlice[wire.InvVect](10),
	})

	return sm, peer
}

func TestAcceptedMetaOnUnlockFailure(t *testing.T) {
	ctx := context.Background()
	txs := transactions.CreateTestTransactionChainWithCount(t, 3)
	tx := txs[1]

	store := newUnlockFailureStore(t, "netsync_unlock_meta")
	_, err := store.Create(ctx, tx, 1)
	require.NoError(t, err)

	sm := &SyncManager{utxoStore: store}

	t.Run("reads the accepted record back when the response carried no metadata", func(t *testing.T) {
		got, err := sm.acceptedMetaOnUnlockFailure(ctx, tx, nil, unlockFailedErr())
		require.NoError(t, err)
		require.NotNil(t, got)
		require.NotZero(t, got.SizeInBytes, "the meta must come from the stored record")
	})

	t.Run("keeps metadata the validator returned", func(t *testing.T) {
		given := &meta.Data{Fee: 7}

		got, err := sm.acceptedMetaOnUnlockFailure(ctx, tx, given, unlockFailedErr())
		require.NoError(t, err)
		require.Same(t, given, got)
	})

	t.Run("stays accepted when the accepted record cannot be read", func(t *testing.T) {
		missing := &SyncManager{logger: ulogger.TestLogger{}, utxoStore: newUnlockFailureStore(t, "netsync_unlock_meta_empty")}

		got, err := missing.acceptedMetaOnUnlockFailure(ctx, tx, nil, unlockFailedErr())
		require.NoError(t, err, "an accepted tx must not turn into a rejection when only the read-back fails")
		require.NotNil(t, got)
		require.Zero(t, got.SizeInBytes, "zero size passes every peer fee filter")
	})

	t.Run("leaves every other result unchanged", func(t *testing.T) {
		other := errors.NewTxInvalidError("bad tx")

		got, err := sm.acceptedMetaOnUnlockFailure(ctx, tx, nil, other)
		require.Nil(t, got)
		require.Equal(t, other, err)

		given := &meta.Data{Fee: 9}

		got, err = sm.acceptedMetaOnUnlockFailure(ctx, tx, given, nil)
		require.NoError(t, err)
		require.Same(t, given, got)
	})
}

// A tx the validator accepted must be announced, not rejected, when only its unlock failed.
func TestHandleTxMsg_UnlockFailureIsAccepted(t *testing.T) {
	tracing.SetupMockTracer()
	initPrometheusMetrics()

	sm, peer := newUnlockSyncManager(t, &validator.MockValidator{Errors: []error{unlockFailedErr()}})

	notifier := &recordingNotifier{MockPeerNotifier: &MockPeerNotifier{}}
	sm.peerNotifier = notifier

	store := newUnlockFailureStore(t, "netsync_unlock_handletx")
	sm.utxoStore = store

	btTx := transactions.CreateTestTransactionChainWithCount(t, 3)[1]

	_, err := store.Create(t.Context(), btTx, 1)
	require.NoError(t, err)

	msg := wire.NewMsgTx(1)
	require.NoError(t, msg.Deserialize(bytes.NewReader(btTx.Bytes())))

	tx := bsvutil.NewTx(msg)

	sm.handleTxMsg(&txMsg{tx: tx, peer: peer})

	_, rejected := sm.rejectedTxns.Get(*tx.Hash())
	require.False(t, rejected, "an accepted tx must not be recorded as rejected")
	require.Equal(t, []chainhash.Hash{*btTx.TxIDChainHash()}, notifier.announced(), "an accepted tx must be announced to peers")
}

// The meta read-back fails too: the tx is still accepted, so it is neither rejected nor kept from relay.
func TestHandleTxMsg_UnlockFailureWithUnreadableMetaIsAccepted(t *testing.T) {
	tracing.SetupMockTracer()
	initPrometheusMetrics()

	sm, peer := newUnlockSyncManager(t, &validator.MockValidator{Errors: []error{unlockFailedErr()}})

	notifier := &recordingNotifier{MockPeerNotifier: &MockPeerNotifier{}}
	sm.peerNotifier = notifier
	sm.utxoStore = newUnlockFailureStore(t, "netsync_unlock_handletx_nometa")

	btTx := transactions.CreateTestTransactionChainWithCount(t, 3)[1]

	msg := wire.NewMsgTx(1)
	require.NoError(t, msg.Deserialize(bytes.NewReader(btTx.Bytes())))

	tx := bsvutil.NewTx(msg)

	sm.handleTxMsg(&txMsg{tx: tx, peer: peer})

	_, rejected := sm.rejectedTxns.Get(*tx.Hash())
	require.False(t, rejected, "an accepted tx must not be recorded as rejected")
	require.Equal(t, []chainhash.Hash{*btTx.TxIDChainHash()}, notifier.announced(), "an accepted tx must still be announced")
}

func TestProcessOrphanTransactions_UnlockFailureIsAccepted(t *testing.T) {
	tracing.SetupMockTracer()
	initPrometheusMetrics()

	sm, _ := newUnlockSyncManager(t, &validator.MockValidator{Errors: []error{unlockFailedErr()}})

	store := newUnlockFailureStore(t, "netsync_unlock_orphan")
	sm.utxoStore = store

	txs := transactions.CreateTestTransactionChainWithCount(t, 3)
	parent, orphan := txs[0], txs[1]

	_, err := store.Create(t.Context(), orphan, 1)
	require.NoError(t, err)

	parents := txmap.NewSyncedMap[chainhash.Hash, struct{}]()
	parents.Set(*parent.TxIDChainHash(), struct{}{})

	sm.orphanTxs.Set(*orphan.TxIDChainHash(), &orphanTxAndParents{tx: orphan, parents: parents, addedAt: time.Now()})

	var accepted []*TxHashAndFee

	sm.processOrphanTransactions(t.Context(), parent.TxIDChainHash(), &accepted)

	require.Len(t, accepted, 1, "an accepted orphan whose unlock failed must be announced")
	require.Equal(t, *orphan.TxIDChainHash(), accepted[0].TxHash)
}

// TestProcessOrphanTransactions_ConflictingOrphanIsDropped pins that an orphan the
// validator rejects as conflicting leaves the orphan pool once its parent arrives,
// instead of staying until it expires and being validated again for each parent. One the
// store has not decided on stays.
func TestProcessOrphanTransactions_ConflictingOrphanIsDropped(t *testing.T) {
	tracing.SetupMockTracer()
	initPrometheusMetrics()

	for name, tc := range map[string]struct {
		rejection error
		kept      bool
	}{
		"stored as conflicting":   {rejection: errors.NewTxConflictingError("double spend")},
		"rejected as conflicting": {rejection: errors.NewTxRejectedConflictingError("double spend")},
		// The store's refusal of an unfinished conflicting record whose creator is at work, as the
		// validator returns it: a storage error with no verdict in its chain.
		"an unfinished conflicting record": {rejection: errors.NewProcessingError("error spending utxos",
			errors.NewStorageError("the stored transaction is not decided")), kept: true},
	} {
		t.Run(name, func(t *testing.T) {
			sm, _ := newUnlockSyncManager(t, &validator.MockValidator{Errors: []error{tc.rejection}})

			txs := transactions.CreateTestTransactionChainWithCount(t, 3)
			parent, orphan := txs[0], txs[1]

			parents := txmap.NewSyncedMap[chainhash.Hash, struct{}]()
			parents.Set(*parent.TxIDChainHash(), struct{}{})

			sm.orphanTxs.Set(*orphan.TxIDChainHash(), &orphanTxAndParents{tx: orphan, parents: parents, addedAt: time.Now()})

			var accepted []*TxHashAndFee

			sm.processOrphanTransactions(t.Context(), parent.TxIDChainHash(), &accepted)

			require.Empty(t, accepted)

			_, stillOrphan := sm.orphanTxs.Get(*orphan.TxIDChainHash())
			require.Equal(t, tc.kept, stillOrphan, "a conflicting orphan is dropped from the pool, an undecided one stays")
		})
	}
}
