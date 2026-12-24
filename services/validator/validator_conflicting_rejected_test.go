package validator

import (
	"context"
	"encoding/binary"
	"fmt"
	"net/url"
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	bec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	teranode_aerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/bsv-blockchain/teranode/stores/utxo/utxoset"
	tpostgres "github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/kafka"
	kafkamessage "github.com/bsv-blockchain/teranode/util/kafka/kafka_message"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	aeroTest "github.com/bsv-blockchain/testcontainers-aerospike-go"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// TestConflictingRejectionIsPublished pins the source of the subtree validators'
// conflict knowledge: a transaction the validator rejects because one of its inputs
// is already spent by a different transaction is published, raw, on the
// policy-rejected topic with Conflicting set. Subtree validation uses it to keep such
// a transaction aside (no UTXO-store write) when a peer subtree contains it.
func TestConflictingRejectionIsPublished(t *testing.T) {
	newFixture := func(t *testing.T, name string) (*Validator, *kafka.KafkaAsyncProducerMock, *bt.Tx, *bt.Tx) {
		ctx := t.Context()
		logger := ulogger.NewErrorTestLogger(t)
		tSettings := test.CreateBaseTestSettings(t)
		tSettings.BlockAssembly.Disabled = true

		utxoStoreURL, err := url.Parse("sqlitememory:///" + name)
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)
		utxoStore.RawDB().SetMaxOpenConns(1)
		require.NoError(t, utxoStore.SetBlockHeight(100))
		require.NoError(t, utxoStore.SetMedianBlockTime(uint32(time.Now().Unix()))) //nolint:gosec

		privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("CONFLICTING_PUBLISH_TEST_KEY!!!!"))
		parentTx := transactions.Create(t,
			transactions.WithCoinbaseData(1, "/conflicting publish test/"),
			transactions.WithP2PKHOutputs(1, 100_000, publicKey),
		)
		_, err = utxoStore.Create(ctx, parentTx, 1, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 1, BlockHeight: 1, SubtreeIdx: 0}))
		require.NoError(t, err)

		winner := transactions.Create(t,
			transactions.WithPrivateKey(privateKey),
			transactions.WithInput(parentTx, 0, privateKey),
			transactions.WithP2PKHOutputs(1, 90_000, publicKey),
		)
		loser := transactions.Create(t,
			transactions.WithPrivateKey(privateKey),
			transactions.WithInput(parentTx, 0, privateKey),
			transactions.WithP2PKHOutputs(1, 80_000, publicKey),
		)

		producer := kafka.NewKafkaAsyncProducerMock()

		validator, err := New(ctx, logger, tSettings, utxoStore, nil, nil, producer, nil, nil)
		require.NoError(t, err)

		v := validator.(*Validator)

		_, err = v.Validate(ctx, winner, 100)
		require.NoError(t, err)

		return v, producer, winner, loser
	}

	t.Run("rejected conflicting tx is published with Conflicting set", func(t *testing.T) {
		v, producer, _, loser := newFixture(t, "conflicting_rejected_published")

		txMeta, err := v.Validate(t.Context(), loser, 100)
		require.Error(t, err)
		require.True(t, errors.Is(err, errors.ErrSpent), "the rejection must be a spend conflict: %v", err)
		require.Nil(t, txMeta, "a rejected conflicting tx is not stored")

		select {
		case msg := <-producer.PublishChannel():
			var m kafkamessage.KafkaTxPolicyRejectedTopicMessage
			require.NoError(t, proto.Unmarshal(msg.Value, &m))
			require.True(t, m.Conflicting)
			require.Equal(t, loser.TxIDChainHash().CloneBytes(), m.TxHash)
			require.Equal(t, loser.SerializeBytes(), m.RawTx)
		default:
			t.Fatal("expected the rejected conflicting tx to be published")
		}
	})

	t.Run("tx created as conflicting is not published", func(t *testing.T) {
		v, producer, _, loser := newFixture(t, "conflicting_rejected_created")

		txMeta, err := v.Validate(t.Context(), loser, 100, WithCreateConflicting(true))
		require.True(t, errors.Is(err, errors.ErrTxConflicting), "block-path create must return conflicting: %v", err)
		require.NotNil(t, txMeta)
		require.True(t, txMeta.Conflicting)

		select {
		case msg := <-producer.PublishChannel():
			t.Fatalf("a tx stored as conflicting must not be published, got %d bytes", len(msg.Value))
		default:
		}
	})
}

// TestConflictingRejectionNeedsEveryFailedSpendToConflict pins that a rejection is only
// marked conflicting when every input that failed to spend is spent by a different tx.
// A tx that also spends a frozen output is invalid, not merely a double spend: it is not
// published as conflicting, so subtree validation does not keep it aside.
func TestConflictingRejectionNeedsEveryFailedSpendToConflict(t *testing.T) {
	newFixture := func(t *testing.T, name string) (*Validator, *kafka.KafkaAsyncProducerMock, *bt.Tx, *bec.PrivateKey, *bec.PublicKey) {
		ctx := t.Context()
		logger := ulogger.NewErrorTestLogger(t)
		tSettings := test.CreateBaseTestSettings(t)
		tSettings.BlockAssembly.Disabled = true

		utxoStoreURL, err := url.Parse("sqlitememory:///" + name)
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)
		utxoStore.RawDB().SetMaxOpenConns(1)
		require.NoError(t, utxoStore.SetBlockHeight(100))
		require.NoError(t, utxoStore.SetMedianBlockTime(uint32(time.Now().Unix()))) //nolint:gosec

		privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("CONFLICTING_FROZEN_TEST_KEY!!!!!"))
		parentTx := transactions.Create(t,
			transactions.WithCoinbaseData(1, "/conflicting frozen test/"),
			transactions.WithP2PKHOutputs(2, 100_000, publicKey),
		)
		_, err = utxoStore.Create(ctx, parentTx, 1, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 1, BlockHeight: 1, SubtreeIdx: 0}))
		require.NoError(t, err)

		utxoHash, err := util.UTXOHashFromOutput(parentTx.TxIDChainHash(), parentTx.Outputs[1], 1)
		require.NoError(t, err)
		require.NoError(t, utxoStore.FreezeUTXOs(ctx, []*utxostore.Spend{{TxID: parentTx.TxIDChainHash(), Vout: 1, UTXOHash: utxoHash}}, tSettings))

		producer := kafka.NewKafkaAsyncProducerMock()

		validator, err := New(ctx, logger, tSettings, utxoStore, nil, nil, producer, nil, nil)
		require.NoError(t, err)

		v := validator.(*Validator)

		winner := transactions.Create(t,
			transactions.WithPrivateKey(privateKey),
			transactions.WithInput(parentTx, 0, privateKey),
			transactions.WithP2PKHOutputs(1, 90_000, publicKey),
		)
		_, err = v.Validate(ctx, winner, 100)
		require.NoError(t, err)

		return v, producer, parentTx, privateKey, publicKey
	}

	requireNotPublished := func(t *testing.T, producer *kafka.KafkaAsyncProducerMock) {
		select {
		case msg := <-producer.PublishChannel():
			t.Fatalf("expected nothing published, got %d bytes", len(msg.Value))
		default:
		}
	}

	t.Run("only conflicting spends", func(t *testing.T) {
		v, producer, parentTx, privateKey, publicKey := newFixture(t, "conflicting_only")

		loser := transactions.Create(t,
			transactions.WithPrivateKey(privateKey),
			transactions.WithInput(parentTx, 0, privateKey),
			transactions.WithP2PKHOutputs(1, 80_000, publicKey),
		)

		_, err := v.Validate(t.Context(), loser, 100)
		require.True(t, errors.Is(err, errors.ErrTxRejectedConflicting), "every failed spend conflicts: %v", err)

		select {
		case msg := <-producer.PublishChannel():
			var m kafkamessage.KafkaTxPolicyRejectedTopicMessage
			require.NoError(t, proto.Unmarshal(msg.Value, &m))
			require.True(t, m.Conflicting)
		default:
			t.Fatal("expected the rejected conflicting tx to be published")
		}
	})

	t.Run("an output of a conflicting tx and a frozen spend", func(t *testing.T) {
		v, producer, parentTx, privateKey, publicKey := newFixture(t, "conflicting_parent_and_frozen")

		// stored as conflicting, the way the block path stores a loser
		loser := transactions.Create(t,
			transactions.WithPrivateKey(privateKey),
			transactions.WithInput(parentTx, 0, privateKey),
			transactions.WithP2PKHOutputs(1, 80_000, publicKey),
		)
		_, err := v.Validate(t.Context(), loser, 100, WithCreateConflicting(true))
		require.True(t, errors.Is(err, errors.ErrTxConflicting), "%v", err)

		select {
		case <-producer.PublishChannel():
			t.Fatal("a tx stored as conflicting is not published")
		default:
		}

		tx := transactions.Create(t,
			transactions.WithPrivateKey(privateKey),
			transactions.WithInput(loser, 0, privateKey),
			transactions.WithInput(parentTx, 1, privateKey),
			transactions.WithP2PKHOutputs(1, 170_000, publicKey),
		)

		_, err = v.Validate(t.Context(), tx, 100)
		require.True(t, errors.Is(err, errors.ErrFrozen), "the frozen input fails: %v", err)
		require.True(t, errors.Is(err, errors.ErrTxConflicting), "the store reports the conflicting parent's output: %v", err)
		require.False(t, errors.Is(err, errors.ErrTxRejectedConflicting), "a frozen input makes the tx invalid, not merely conflicting: %v", err)

		requireNotPublished(t, producer)
	})

	// the stores join the per-input errors in place, so whichever input fails first carries
	// the others in its chain: both orders must be classified by each input's own error
	for _, frozenFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("a conflicting and a frozen spend, frozen first %v", frozenFirst), func(t *testing.T) {
			v, producer, parentTx, privateKey, publicKey := newFixture(t, fmt.Sprintf("conflicting_and_frozen_%v", frozenFirst))

			first, second := uint32(0), uint32(1)
			if frozenFirst {
				first, second = 1, 0
			}

			loser := transactions.Create(t,
				transactions.WithPrivateKey(privateKey),
				transactions.WithInput(parentTx, first, privateKey),
				transactions.WithInput(parentTx, second, privateKey),
				transactions.WithP2PKHOutputs(1, 180_000, publicKey),
			)

			_, err := v.Validate(t.Context(), loser, 100)
			require.True(t, errors.Is(err, errors.ErrFrozen), "the frozen input fails: %v", err)
			require.True(t, errors.Is(err, errors.ErrSpent), "the spent input fails: %v", err)
			require.False(t, errors.Is(err, errors.ErrTxRejectedConflicting), "a frozen input makes the tx invalid, not merely conflicting: %v", err)

			requireNotPublished(t, producer)
		})
	}
}

// TestBlockPathCreatesConflictingOnlyWhenEveryFailedSpendConflicts pins the block path:
// a tx in a block whose only failed spends are double spends is created as conflicting,
// but one that also spends an immature coinbase is invalid and must not be created at all,
// whatever the order of its inputs. Creating it as conflicting dropped the maturity failure
// and let the block through.
func TestBlockPathCreatesConflictingOnlyWhenEveryFailedSpendConflicts(t *testing.T) {
	for _, immatureFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("immature first %v", immatureFirst), func(t *testing.T) {
			ctx := t.Context()
			logger := ulogger.NewErrorTestLogger(t)
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.BlockAssembly.Disabled = true

			utxoStoreURL, err := url.Parse(fmt.Sprintf("sqlitememory:///block_path_immature_%v", immatureFirst))
			require.NoError(t, err)

			utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
			require.NoError(t, err)
			utxoStore.RawDB().SetMaxOpenConns(1)
			require.NoError(t, utxoStore.SetBlockHeight(100))
			require.NoError(t, utxoStore.SetMedianBlockTime(uint32(time.Now().Unix()))) //nolint:gosec

			privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("BLOCK_PATH_IMMATURE_TEST_KEY!!!!"))

			parentTx := transactions.Create(t,
				transactions.WithCoinbaseData(1, "/block path immature parent/"),
				transactions.WithP2PKHOutputs(1, 100_000, publicKey),
			)
			_, err = utxoStore.Create(ctx, parentTx, 1, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 1, BlockHeight: 1, SubtreeIdx: 0}))
			require.NoError(t, err)

			// mined at the current height, so it matures only after the next block
			immatureCoinbase := transactions.Create(t,
				transactions.WithCoinbaseData(100, "/block path immature coinbase/"),
				transactions.WithP2PKHOutputs(1, 100_000, publicKey),
			)
			_, err = utxoStore.Create(ctx, immatureCoinbase, 100, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 100, BlockHeight: 100, SubtreeIdx: 0}))
			require.NoError(t, err)

			validator, err := New(ctx, logger, tSettings, utxoStore, nil, nil, nil, nil, nil)
			require.NoError(t, err)

			winner := transactions.Create(t,
				transactions.WithPrivateKey(privateKey),
				transactions.WithInput(parentTx, 0, privateKey),
				transactions.WithP2PKHOutputs(1, 90_000, publicKey),
			)
			_, err = validator.Validate(ctx, winner, 100)
			require.NoError(t, err)

			first := transactions.WithInput(parentTx, 0, privateKey)
			second := transactions.WithInput(immatureCoinbase, 0, privateKey)

			if immatureFirst {
				first, second = second, first
			}

			tx := transactions.Create(t,
				transactions.WithPrivateKey(privateKey),
				first,
				second,
				transactions.WithP2PKHOutputs(1, 180_000, publicKey),
			)

			txMeta, err := validator.Validate(ctx, tx, 100, WithCreateConflicting(true))
			require.Error(t, err)
			require.True(t, errors.Is(err, errors.ErrTxCoinbaseImmature), "the immature input fails: %v", err)
			require.False(t, errors.Is(err, errors.ErrTxConflicting), "an immature coinbase spend is not merely conflicting: %v", err)
			require.True(t, errors.Is(err, errors.ErrTxInvalid), "the block's tx is invalid at the block's height: %v", err)
			require.Nil(t, txMeta)

			err = utxoStore.GetMeta(ctx, tx.TxIDChainHash(), &meta.Data{})
			require.True(t, errors.Is(err, errors.ErrTxNotFound), "the tx is not created, as conflicting or otherwise: %v", err)
		})
	}
}

// TestBlockPathSpendOfImmatureCoinbaseIsInvalid pins the verdict for a block's tx that spends an
// immature coinbase, alone or next to a double spend: the tx is invalid at the block's height, so
// the block is. Without TX_INVALID in the error, subtree and block validation saw a processing
// error and retried the block forever instead of marking it invalid. The same spend outside a
// block is not invalid: the coinbase matures, so a later block may include it. A frozen output is
// never a verdict, in a block or not: freezes and reassignment holds are this node's state, and a
// node that differs must not mark an honest block invalid or charge its peer. An immature output
// another candidate already spent, at a height where it was mature, is still immature here: the
// SQL store answers that spend UTXO_SPENT without checking maturity, and the tx must not be
// created as conflicting.
func TestBlockPathSpendOfImmatureCoinbaseIsInvalid(t *testing.T) {
	type fixture struct {
		v                                 *Validator
		utxoStore                         utxostore.Store
		parentTx, coinbase, spentCoinbase *bt.Tx
		privateKey                        *bec.PrivateKey
		publicKey                         *bec.PublicKey
	}

	newFixture := func(t *testing.T, name string) fixture {
		ctx := t.Context()
		logger := ulogger.NewErrorTestLogger(t)
		tSettings := test.CreateBaseTestSettings(t)
		tSettings.BlockAssembly.Disabled = true

		utxoStoreURL, err := url.Parse("sqlitememory:///" + name)
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)
		utxoStore.RawDB().SetMaxOpenConns(1)
		require.NoError(t, utxoStore.SetBlockHeight(100))
		require.NoError(t, utxoStore.SetMedianBlockTime(uint32(time.Now().Unix()))) //nolint:gosec

		privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("BLOCK_PATH_INVALID_SPEND_KEY!!!!"))

		// output 0 is double spent by the winner below, output 1 is frozen
		parentTx := transactions.Create(t,
			transactions.WithCoinbaseData(1, "/block path invalid spend parent/"),
			transactions.WithP2PKHOutputs(2, 100_000, publicKey),
		)
		_, err = utxoStore.Create(ctx, parentTx, 1, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 1, BlockHeight: 1, SubtreeIdx: 0}))
		require.NoError(t, err)

		utxoHash, err := util.UTXOHashFromOutput(parentTx.TxIDChainHash(), parentTx.Outputs[1], 1)
		require.NoError(t, err)
		require.NoError(t, utxoStore.FreezeUTXOs(ctx, []*utxostore.Spend{{TxID: parentTx.TxIDChainHash(), Vout: 1, UTXOHash: utxoHash}}, tSettings))

		// mined at the current height, so it matures only after the next block
		coinbase := transactions.Create(t,
			transactions.WithCoinbaseData(100, "/block path invalid spend coinbase/"),
			transactions.WithP2PKHOutputs(1, 100_000, publicKey),
		)
		_, err = utxoStore.Create(ctx, coinbase, 100, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 100, BlockHeight: 100, SubtreeIdx: 0}))
		require.NoError(t, err)

		// also mined at the current height; another candidate, one block higher, already spent it
		spentCoinbase := transactions.Create(t,
			transactions.WithCoinbaseData(100, "/block path invalid spend spent coinbase/"),
			transactions.WithP2PKHOutputs(1, 100_000, publicKey),
		)
		_, err = utxoStore.Create(ctx, spentCoinbase, 100, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 100, BlockHeight: 100, SubtreeIdx: 1}))
		require.NoError(t, err)

		otherCandidateSpend := transactions.Create(t,
			transactions.WithPrivateKey(privateKey),
			transactions.WithInput(spentCoinbase, 0, privateKey),
			transactions.WithP2PKHOutputs(1, 80_000, publicKey),
		)
		_, err = utxoStore.Spend(ctx, otherCandidateSpend, 101)
		require.NoError(t, err)

		validator, err := New(ctx, logger, tSettings, utxoStore, nil, nil, nil, nil, nil)
		require.NoError(t, err)

		v := validator.(*Validator)

		winner := transactions.Create(t,
			transactions.WithPrivateKey(privateKey),
			transactions.WithInput(parentTx, 0, privateKey),
			transactions.WithP2PKHOutputs(1, 90_000, publicKey),
		)
		_, err = v.Validate(ctx, winner, 100)
		require.NoError(t, err)

		return fixture{v: v, utxoStore: utxoStore, parentTx: parentTx, coinbase: coinbase, spentCoinbase: spentCoinbase, privateKey: privateKey, publicKey: publicKey}
	}

	spending := func(t *testing.T, f fixture, immature, frozen, doubleSpend, spentImmature bool) *bt.Tx {
		opts := []transactions.TxOption{transactions.WithPrivateKey(f.privateKey)}

		if spentImmature {
			opts = append(opts, transactions.WithInput(f.spentCoinbase, 0, f.privateKey))
		}

		if doubleSpend {
			opts = append(opts, transactions.WithInput(f.parentTx, 0, f.privateKey))
		}

		if immature {
			opts = append(opts, transactions.WithInput(f.coinbase, 0, f.privateKey))
		}

		if frozen {
			opts = append(opts, transactions.WithInput(f.parentTx, 1, f.privateKey))
		}

		return transactions.Create(t, append(opts, transactions.WithP2PKHOutputs(1, 50_000, f.publicKey))...)
	}

	cases := []struct {
		name                                         string
		immature, frozen, doubleSpend, spentImmature bool
	}{
		{name: "immature", immature: true},
		{name: "frozen", frozen: true},
		{name: "immature and double spend", immature: true, doubleSpend: true},
		{name: "frozen and double spend", frozen: true, doubleSpend: true},
		{name: "immature and already spent", spentImmature: true},
		{name: "immature and already spent, and frozen", spentImmature: true, frozen: true},
	}

	for i, c := range cases {
		t.Run(c.name+" in a block", func(t *testing.T) {
			f := newFixture(t, fmt.Sprintf("block_invalid_spend_%d", i))
			tx := spending(t, f, c.immature, c.frozen, c.doubleSpend, c.spentImmature)

			txMeta, err := f.v.Validate(t.Context(), tx, 100, WithCreateConflicting(true), WithSkipPolicyChecks(true))
			require.Error(t, err)
			require.Nil(t, txMeta)

			if c.frozen && !c.spentImmature {
				require.False(t, errors.Is(err, errors.ErrTxInvalid), "a frozen output is this node's state, not a verdict: %v", err)
				return
			}

			require.True(t, errors.Is(err, errors.ErrTxInvalid), "%v", err)
			require.False(t, errors.Is(err, errors.ErrTxPolicy), "a policy error is never charged as invalid: %v", err)

			var top *errors.Error
			require.True(t, errors.As(err, &top))
			require.Equal(t, errors.ERR_TX_INVALID, top.Code(), "the verdict is on top, not under a processing error: %v", err)

			_, err = f.utxoStore.Get(t.Context(), tx.TxIDChainHash())
			require.True(t, errors.Is(err, errors.ErrTxNotFound), "an invalid tx is never created, not even as conflicting: %v", err)
		})

		t.Run(c.name+" below a checkpoint", func(t *testing.T) {
			f := newFixture(t, fmt.Sprintf("checkpoint_invalid_spend_%d", i))
			tx := spending(t, f, c.immature, c.frozen, c.doubleSpend, c.spentImmature)

			// a checkpointed block is valid by definition; a failure there is ours
			_, err := f.v.Validate(t.Context(), tx, 100, WithCreateConflicting(true), WithSkipPolicyChecks(true), WithSkipScriptValidation(true))
			require.Error(t, err)
			require.False(t, errors.Is(err, errors.ErrTxInvalid), "%v", err)
		})

		t.Run(c.name+" outside a block", func(t *testing.T) {
			f := newFixture(t, fmt.Sprintf("mempool_invalid_spend_%d", i))
			tx := spending(t, f, c.immature, c.frozen, c.doubleSpend, c.spentImmature)

			_, err := f.v.Validate(t.Context(), tx, 100)
			require.Error(t, err)
			require.False(t, errors.Is(err, errors.ErrTxInvalid), "%v", err)
		})
	}
}

// recordStateShim makes the txid of one transaction hold a record that is not a transaction: a
// create of it fails with ErrTxExists and its meta reads as the given state, while every other call
// goes to the real store. Clearing the hold removes the state when clearResult is set.
type recordStateShim struct {
	utxostore.Store

	hash         chainhash.Hash
	state        meta.Data
	active       bool
	clearResult  bool
	clearErr     error
	clearAdopt   []bool
	setConflicts int
	// holds is what the store says of removing losers; the first takes marks answer gone, after
	// onTake.
	holds  bool
	takes  int
	marks  int
	onTake func()
}

func (s *recordStateShim) HoldsLosers() bool { return s.holds }

func (s *recordStateShim) MarkBlockSeen(ctx context.Context, hashes []chainhash.Hash) ([]bool, error) {
	s.marks++

	if s.takes == 0 {
		return s.Store.MarkBlockSeen(ctx, hashes)
	}

	s.takes--

	if s.onTake != nil {
		s.onTake()
	}

	missing := make([]bool, len(hashes))
	for i := range missing {
		missing[i] = true
	}

	return missing, nil
}

func (s *recordStateShim) SpendAndCreate(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxostore.CreateOption) (*meta.Data, []*utxostore.Spend, error) {
	o, err := utxostore.ParseCreateOptions(opts...)
	if err != nil {
		return nil, nil, err
	}

	if s.active && o.CreateOnly && *tx.TxIDChainHash() == s.hash {
		return nil, nil, errors.NewTxExistsError("transaction already exists: %s", s.hash.String())
	}

	return s.Store.SpendAndCreate(ctx, tx, blockHeight, opts...)
}

func (s *recordStateShim) GetMeta(ctx context.Context, hash *chainhash.Hash, data *meta.Data) error {
	if s.active && *hash == s.hash {
		*data = s.state

		return nil
	}

	return s.Store.GetMeta(ctx, hash, data)
}

func (s *recordStateShim) ClearCreateFirstHold(_ context.Context, _ *chainhash.Hash, adopt bool) (bool, error) {
	s.clearAdopt = append(s.clearAdopt, adopt)

	if s.clearErr != nil {
		return false, s.clearErr
	}

	if s.clearResult {
		s.active = false
	}

	return s.clearResult, nil
}

func (s *recordStateShim) SetConflicting(ctx context.Context, hashes []chainhash.Hash, value bool) ([]*utxostore.Spend, []chainhash.Hash, error) {
	s.setConflicts++

	return s.Store.SetConflicting(ctx, hashes, value)
}

// TestBlockPathConflictingFallbackOverARecordThatIsNotATransaction pins the conflicting fallback of a
// block's double-spend when the txid already holds a create-first record that carries no transaction:
// the hold a rolled back attempt leaves, or a tentative record another attempt owns. The fallback must
// not mark such a record conflicting, which dereferences the transaction it does not have and, in a
// batched call, ends the process. A hold in block context is cleared and the create runs again; a
// hold that cannot be cleared, or a tentative record, is a retryable error.
func TestBlockPathConflictingFallbackOverARecordThatIsNotATransaction(t *testing.T) {
	hold := meta.Data{Creating: true, RollingBack: true, Hold: true, Attempt: []byte{1, 2, 3}}
	tentative := meta.Data{Creating: true, Attempt: []byte{1, 2, 3}}
	rollingBack := meta.Data{Creating: true, RollingBack: true, Attempt: []byte{1, 2, 3}}

	newFixture := func(t *testing.T, name string, state meta.Data) (*Validator, *recordStateShim, *bt.Tx) {
		ctx := t.Context()
		logger := ulogger.NewErrorTestLogger(t)
		tSettings := test.CreateBaseTestSettings(t)
		tSettings.BlockAssembly.Disabled = true

		utxoStoreURL, err := url.Parse("sqlitememory:///" + name)
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)
		utxoStore.RawDB().SetMaxOpenConns(1)
		require.NoError(t, utxoStore.SetBlockHeight(100))
		require.NoError(t, utxoStore.SetMedianBlockTime(uint32(time.Now().Unix()))) //nolint:gosec

		privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("CONFLICTING_HOLD_TEST_KEY!!!!!!!"))
		parentTx := transactions.Create(t,
			transactions.WithCoinbaseData(1, "/conflicting hold test/"),
			transactions.WithP2PKHOutputs(1, 100_000, publicKey),
		)
		_, err = utxoStore.Create(ctx, parentTx, 1, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 1, BlockHeight: 1, SubtreeIdx: 0}))
		require.NoError(t, err)

		winner := transactions.Create(t,
			transactions.WithPrivateKey(privateKey),
			transactions.WithInput(parentTx, 0, privateKey),
			transactions.WithP2PKHOutputs(1, 90_000, publicKey),
		)
		loser := transactions.Create(t,
			transactions.WithPrivateKey(privateKey),
			transactions.WithInput(parentTx, 0, privateKey),
			transactions.WithP2PKHOutputs(1, 80_000, publicKey),
		)

		shim := &recordStateShim{Store: utxoStore, hash: *loser.TxIDChainHash(), state: state}

		validator, err := New(ctx, logger, tSettings, shim, nil, nil, nil, nil, nil)
		require.NoError(t, err)

		v := validator.(*Validator)

		_, err = v.Validate(ctx, winner, 100)
		require.NoError(t, err)

		shim.active = true

		return v, shim, loser
	}

	t.Run("a hold is cleared in block context and the tx is created as conflicting", func(t *testing.T) {
		v, shim, loser := newFixture(t, "conflicting_hold_cleared", hold)
		shim.clearResult = true

		txMeta, err := v.Validate(t.Context(), loser, 100, WithCreateConflicting(true))
		require.ErrorIs(t, err, errors.ErrTxConflicting)
		require.NotNil(t, txMeta)
		require.True(t, txMeta.Conflicting)
		require.Equal(t, []bool{true}, shim.clearAdopt, "the fallback is block context, so it adopts the hold")
		require.Zero(t, shim.setConflicts, "a hold is never marked conflicting")

		stored := &meta.Data{}
		require.NoError(t, shim.Store.GetMeta(t.Context(), loser.TxIDChainHash(), stored))
		require.True(t, stored.Conflicting, "the tx was created as conflicting once the hold was gone")
	})

	t.Run("a hold that cannot be cleared is a retryable error", func(t *testing.T) {
		v, shim, loser := newFixture(t, "conflicting_hold_busy", hold)

		txMeta, err := v.Validate(t.Context(), loser, 100, WithCreateConflicting(true))
		require.True(t, errors.IsRetryableError(err), "the block is kept for a retry: %v", err)
		require.False(t, errors.Is(err, errors.ErrTxConflicting), "the tx is not decided: %v", err)
		require.Nil(t, txMeta)
		require.Equal(t, []bool{true}, shim.clearAdopt)
		require.Zero(t, shim.setConflicts)
		require.ErrorIs(t, shim.Store.GetMeta(t.Context(), loser.TxIDChainHash(), &meta.Data{}), errors.ErrTxNotFound, "nothing was created")
	})

	t.Run("a failed clear is a retryable error", func(t *testing.T) {
		v, shim, loser := newFixture(t, "conflicting_hold_clear_error", hold)
		shim.clearErr = errors.NewStorageError("clear boom")

		_, err := v.Validate(t.Context(), loser, 100, WithCreateConflicting(true))
		require.True(t, errors.IsRetryableError(err), "the block is kept for a retry: %v", err)
		require.Zero(t, shim.setConflicts)
	})

	// At lanes the pruner removes a due loser, so the stored one is held before the verdict.
	for i, tc := range []struct {
		name           string
		holds, removed bool
		takes, marks   int
		undecided      bool
	}{
		{name: "a stored loser is held before the verdict", holds: true, marks: 1},
		{name: "a stored loser taken before the hold is created again", holds: true, takes: 1, removed: true, marks: 1},
		{name: "a stored loser taken before every hold is a retryable error", holds: true, takes: 2, marks: 2, undecided: true},
		{name: "below lanes nothing is held"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, shim, loser := newFixture(t, fmt.Sprintf("conflicting_stored_%d", i), meta.Data{})
			shim.active = false

			_, err := v.Validate(t.Context(), loser, 100, WithCreateConflicting(true))
			require.ErrorIs(t, err, errors.ErrTxConflicting)

			shim.holds, shim.takes, shim.marks = tc.holds, tc.takes, 0
			if tc.removed {
				shim.onTake = func() { require.NoError(t, shim.Store.Delete(t.Context(), loser.TxIDChainHash())) }
			}

			_, err = v.Validate(t.Context(), loser, 100, WithCreateConflicting(true))
			require.Equal(t, tc.marks, shim.marks)

			if tc.undecided {
				require.True(t, errors.IsRetryableError(err), "the block is kept for a retry: %v", err)
				require.NotErrorIs(t, err, errors.ErrTxConflicting)

				return
			}

			require.ErrorIs(t, err, errors.ErrTxConflicting)

			stored := &meta.Data{}
			require.NoError(t, shim.Store.GetMeta(t.Context(), loser.TxIDChainHash(), stored))
			require.True(t, stored.Conflicting)
		})
	}

	for name, state := range map[string]meta.Data{"a tentative record": tentative, "a rolling back record": rollingBack} {
		t.Run(name+" is a retryable error and is left alone", func(t *testing.T) {
			v, shim, loser := newFixture(t, "conflicting_state_"+fmt.Sprint(len(name)), state)

			txMeta, err := v.Validate(t.Context(), loser, 100, WithCreateConflicting(true))
			require.True(t, errors.IsRetryableError(err), "the block is kept for a retry: %v", err)
			require.False(t, errors.Is(err, errors.ErrTxConflicting), "the tx is not decided: %v", err)
			require.Nil(t, txMeta)
			require.Empty(t, shim.clearAdopt, "only a hold is cleared")
			require.Zero(t, shim.setConflicts, "another attempt's record is not marked conflicting")
		})
	}
}

// A block's transaction that loses a double spend is stored as conflicting with its parents' lane
// positions, as a transaction stored by the primary create is.
func TestBlockPathConflictingLoserCarriesItsParentsLanePositions(t *testing.T) {
	ctx := context.Background()

	backends := map[string]func(t *testing.T, tSettings *settings.Settings) (utxostore.Store, func(t *testing.T, hash *chainhash.Hash) []uint64){
		"aerospike": func(t *testing.T, tSettings *settings.Settings) (utxostore.Store, func(t *testing.T, hash *chainhash.Hash) []uint64) {
			container, err := aeroTest.RunContainer(ctx, aeroTest.WithImage(test.AerospikeImage), aeroTest.WithTTLSupport("test"))
			test.SkipIfContainerUnavailable(t, err)
			t.Cleanup(func() { require.NoError(t, container.Terminate(context.Background())) })

			host, err := container.Host(ctx)
			require.NoError(t, err)

			port, err := container.ServicePort(ctx)
			require.NoError(t, err)

			aeroURL, err := url.Parse(fmt.Sprintf("aerospike://%s:%d/test?set=test&expiration=1m&externalStore=file://%s", host, port, t.TempDir()))
			require.NoError(t, err)

			store, err := teranode_aerospike.New(ctx, ulogger.NewErrorTestLogger(t), tSettings, aeroURL)
			require.NoError(t, err)
			t.Cleanup(func() { _ = store.Close(ctx) })

			client, err := uaerospike.NewClient(host, port)
			require.NoError(t, err)
			t.Cleanup(client.Close)

			return store, func(t *testing.T, hash *chainhash.Hash) []uint64 {
				key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(hash, 0))
				require.NoError(t, err)

				rec, err := client.Get(nil, key, fields.ParentLanePositions.String())
				require.NoError(t, err)

				list, ok := rec.Bins[fields.ParentLanePositions.String()].([]interface{})
				if !ok {
					return nil
				}

				positions := make([]uint64, len(list))
				for i, v := range list {
					n, isInt := v.(int)
					require.True(t, isInt)

					positions[i] = lane.FromSigned(int64(n))
				}

				return positions
			}
		},
		"utxoset": func(t *testing.T, tSettings *settings.Settings) (utxostore.Store, func(t *testing.T, hash *chainhash.Hash) []uint64) {
			dsn, cleanup, err := tpostgres.SetupTestPostgresContainer()
			if err != nil {
				test.SkipIfContainerUnavailable(t, err)
				t.Fatalf("postgres container unavailable: %v", err)
			}

			t.Cleanup(func() { _ = cleanup() })

			u, err := url.Parse(dsn)
			require.NoError(t, err)

			first, err := utxoset.New(ctx, ulogger.TestLogger{}, tSettings, u)
			require.NoError(t, err)
			require.NoError(t, first.PrepareLaneSchema(ctx))
			require.NoError(t, first.Close(ctx))

			store, err := utxoset.New(ctx, ulogger.TestLogger{}, tSettings, u)
			require.NoError(t, err)
			t.Cleanup(func() { _ = store.Close(ctx) })

			pool, err := pgxpool.New(ctx, dsn)
			require.NoError(t, err)
			t.Cleanup(pool.Close)

			return store, func(t *testing.T, hash *chainhash.Hash) []uint64 {
				var stored []byte
				require.NoError(t, pool.QueryRow(ctx, `SELECT parent_lane_positions FROM tx_ident WHERE txid = $1`, hash[:]).Scan(&stored))

				var positions []uint64
				for ; len(stored) >= lane.PositionSize; stored = stored[lane.PositionSize:] {
					positions = append(positions, binary.LittleEndian.Uint64(stored))
				}

				return positions
			}
		},
	}

	for name, open := range backends {
		t.Run(name, func(t *testing.T) {
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.BlockAssembly.Disabled = true
			tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

			store, storedParentLanes := open(t, tSettings)
			require.NoError(t, store.SetBlockHeight(100))
			require.NoError(t, store.SetMedianBlockTime(uint32(time.Now().Unix()))) //nolint:gosec

			taker, ok := store.(utxostore.LanePositionTaker)
			require.True(t, ok)
			taker.SetLanePositionSource(tests.NewScriptedLanePositions(lane.Pack(7, 1), lane.Pack(7, 2), lane.Pack(7, 3), lane.Pack(7, 4), lane.Pack(7, 5)))

			privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("CONFLICTING_LANE_POSITIONS_TEST!"))
			parent := transactions.Create(t,
				transactions.WithCoinbaseData(1, "/conflicting lane positions/"),
				transactions.WithP2PKHOutputs(1, 100_000, publicKey),
			)
			_, _, err := store.SpendAndCreate(ctx, parent, 1, utxostore.WithCreateOnly(), utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 1, BlockHeight: 1}))
			require.NoError(t, err)

			read, err := store.Get(ctx, parent.TxIDChainHash(), fields.LanePosition)
			require.NoError(t, err)
			require.True(t, lane.Valid(read.LanePosition), "precondition: the parent holds a position")

			winner := transactions.Create(t,
				transactions.WithPrivateKey(privateKey),
				transactions.WithInput(parent, 0, privateKey),
				transactions.WithP2PKHOutputs(1, 90_000, publicKey),
			)
			loser := transactions.Create(t,
				transactions.WithPrivateKey(privateKey),
				transactions.WithInput(parent, 0, privateKey),
				transactions.WithP2PKHOutputs(1, 80_000, publicKey),
			)

			validator, err := New(ctx, ulogger.NewErrorTestLogger(t), tSettings, store, nil, nil, nil, nil, nil)
			require.NoError(t, err)

			_, err = validator.Validate(ctx, winner, 100)
			require.NoError(t, err)

			txMeta, err := validator.ValidateWithOptions(ctx, loser, 100, ProcessOptions(WithCreateConflicting(true)))
			require.ErrorIs(t, err, errors.ErrTxConflicting)
			require.NotNil(t, txMeta)
			require.True(t, txMeta.Conflicting)

			require.Equal(t, []uint64{read.LanePosition}, storedParentLanes(t, loser.TxIDChainHash()))
		})
	}
}

// TestBlockPathConflictingFallbackSettlesATentativeRecord drives, on a real Aerospike, the sequence
// that left a block refused on every retry:
//
//  1. A create-first attempt writes the tentative record of a transaction and stops before every
//     input is spent.
//  2. Another transaction spends one of the inputs it had not spent.
//  3. A block that contains the first transaction arrives. Its spend is refused as a double spend,
//     the roll-forward of the tentative record is refused for the same reason, and the create of
//     the transaction as conflicting finds that record in its way.
//
// The pruner sweep would roll the record back, but it runs when the chain advances, and the block is
// what stops the chain. The block's own validation must therefore settle the record: with no spender
// of the attempt holding a live lease, it rolls the attempt back and stores the transaction as
// conflicting. The case runs with create-first on and with it off, where the record was left by an
// attempt that ran before the setting was turned off.
func TestBlockPathConflictingFallbackSettlesATentativeRecord(t *testing.T) {
	ctx := t.Context()

	container, err := aeroTest.RunContainer(ctx, aeroTest.WithImage(test.AerospikeImage), aeroTest.WithTTLSupport("test"))
	test.SkipIfContainerUnavailable(t, err)

	t.Cleanup(func() {
		require.NoError(t, container.Terminate(context.Background()))
	})

	host, err := container.Host(ctx)
	require.NoError(t, err)

	port, err := container.ServicePort(ctx)
	require.NoError(t, err)

	aeroURL, err := url.Parse(fmt.Sprintf("aerospike://%s:%d/test?set=test&expiration=1m&externalStore=file://./data/externalStore", host, port))
	require.NoError(t, err)

	privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("TENTATIVE_IN_THE_WAY_TEST_KEY!!!"))

	type fixture struct {
		v       *Validator
		store   *teranode_aerospike.Store
		inBlock *bt.Tx
		rival   *bt.Tx
		attempt []byte
	}

	// newFixture leaves the tentative record of inBlock, with its first input spent by it and its
	// second input spent by rival. The lease of the attempt that wrote the record is still on it.
	newFixture := func(t *testing.T, label string, createFirst bool) fixture {
		logger := ulogger.NewErrorTestLogger(t)
		tSettings := test.CreateBaseTestSettings(t)
		tSettings.BlockAssembly.Disabled = true
		tSettings.UtxoStore.UseCreateFirstOrder = createFirst

		store, err := teranode_aerospike.New(ctx, logger, tSettings, aeroURL)
		require.NoError(t, err)

		store.SetExternalStore(memory.New())
		require.NoError(t, store.SetBlockHeight(100))
		require.NoError(t, store.SetMedianBlockTime(uint32(time.Now().Unix()))) //nolint:gosec

		parent := transactions.Create(t,
			transactions.WithCoinbaseData(1, "/tentative in the way "+label+"/"),
			transactions.WithP2PKHOutputs(2, 100_000, publicKey),
		)
		_, err = store.Create(ctx, parent, 1, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 1, BlockHeight: 1, SubtreeIdx: 0}))
		require.NoError(t, err)

		inBlock := transactions.Create(t,
			transactions.WithPrivateKey(privateKey),
			transactions.WithInput(parent, 0, privateKey),
			transactions.WithInput(parent, 1, privateKey),
			transactions.WithP2PKHOutputs(1, 150_000, publicKey),
		)
		rival := transactions.Create(t,
			transactions.WithPrivateKey(privateKey),
			transactions.WithInput(parent, 1, privateKey),
			transactions.WithP2PKHOutputs(1, 80_000, publicKey),
		)

		validator, err := New(ctx, logger, tSettings, store, nil, nil, nil, nil, nil)
		require.NoError(t, err)

		v := validator.(*Validator)

		md, err := store.Create(ctx, inBlock, 100, utxostore.WithCreating(true))
		require.NoError(t, err, "step 1: the tentative record is written")

		_, err = v.Validate(ctx, rival, 100)
		require.NoError(t, err, "step 2: another transaction spends the second input")

		_, err = store.Spend(ctx, inBlock, 100)
		require.ErrorIs(t, err, errors.ErrSpent, "the attempt cannot spend its second input")

		return fixture{v: v, store: store, inBlock: inBlock, rival: rival, attempt: md.Attempt}
	}

	spenderOf := func(t *testing.T, f fixture, input int) *chainhash.Hash {
		spends, err := utxostore.GetSpends(f.inBlock)
		require.NoError(t, err)

		resp, err := f.store.GetSpend(ctx, spends[input])
		require.NoError(t, err)

		if resp.SpendingData == nil {
			return nil
		}

		return resp.SpendingData.TxID
	}

	for _, createFirst := range []bool{true, false} {
		name := "create-first on"
		if !createFirst {
			name = "create-first off"
		}

		t.Run(name+": the block stores the transaction as conflicting", func(t *testing.T) {
			f := newFixture(t, name+" settled", createFirst)
			hash := f.inBlock.TxIDChainHash()

			require.Equal(t, hash, spenderOf(t, f, 0), "precondition: the attempt spent its first input")
			require.Equal(t, f.rival.TxIDChainHash(), spenderOf(t, f, 1), "precondition: the rival spent its second input")

			require.NoError(t, f.store.ReleaseSpendLease(ctx, hash, f.attempt, f.attempt), "the attempt that wrote the record is gone, so its lease is no longer live")

			txMeta, err := f.v.Validate(ctx, f.inBlock, 100, WithCreateConflicting(true))
			require.ErrorIs(t, err, errors.ErrTxConflicting, "step 3: the block's transaction is decided, not left for a retry")
			require.NotNil(t, txMeta)
			require.True(t, txMeta.Conflicting)

			stored := &meta.Data{}
			require.NoError(t, f.store.GetMeta(ctx, hash, stored))
			require.True(t, stored.Conflicting, "the transaction is stored as conflicting")
			require.False(t, stored.Creating, "the tentative record is gone")
			require.False(t, stored.Hold, "and so is the hold its rollback left")

			require.Nil(t, spenderOf(t, f, 0), "the rollback reversed the spend the attempt had made")
			require.Equal(t, f.rival.TxIDChainHash(), spenderOf(t, f, 1), "the spend of the rival is untouched")
		})

		t.Run(name+": a rollback that its owner left open is finished by the block, which stores the transaction as conflicting", func(t *testing.T) {
			f := newFixture(t, name+" open rollback", createFirst)
			hash := f.inBlock.TxIDChainHash()

			// The owner of the rollback set its marker and stopped before it reversed anything, and its
			// hold is not busy. The record is rolling back and is not a hold.
			require.NoError(t, f.store.ReleaseSpendLease(ctx, hash, f.attempt, f.attempt))

			began, err := f.store.BeginCreateFirstRollback(ctx, hash, f.attempt)
			require.NoError(t, err)
			require.True(t, began)
			require.NoError(t, f.store.ReleaseRollbackHold(ctx, hash, f.attempt))

			open := &meta.Data{}
			require.NoError(t, f.store.GetMeta(ctx, hash, open))
			require.True(t, open.RollingBack, "precondition: the rollback has begun")
			require.False(t, open.Hold, "precondition: and has not ended")
			require.Equal(t, hash, spenderOf(t, f, 0), "precondition: the spend of the attempt is not reversed")

			// A block validates its transactions with locks ignored (blockTxValidatorOptions), which
			// is what lets the create-first call clear the hold that the finish leaves.
			txMeta, err := f.v.Validate(ctx, f.inBlock, 100, WithCreateConflicting(true), WithIgnoreLocked(true))
			require.ErrorIs(t, err, errors.ErrTxConflicting, "the block's transaction is decided, and does not wait for the sweep")
			require.NotNil(t, txMeta)
			require.True(t, txMeta.Conflicting)

			stored := &meta.Data{}
			require.NoError(t, f.store.GetMeta(ctx, hash, stored))
			require.True(t, stored.Conflicting, "the transaction is stored as conflicting")
			require.False(t, stored.Creating, "the record of the attempt is gone")
			require.False(t, stored.RollingBack)
			require.False(t, stored.Hold, "and so is the hold its rollback left")

			require.Nil(t, spenderOf(t, f, 0), "the block finished the rollback, which reversed the spend the attempt had made")
			require.Equal(t, f.rival.TxIDChainHash(), spenderOf(t, f, 1), "the spend of the rival is untouched")
		})

		t.Run(name+": with no record in the way, the block stores the transaction as conflicting", func(t *testing.T) {
			f := newFixture(t, name+" fresh", createFirst)
			hash := f.inBlock.TxIDChainHash()

			// The attempt that left the record is rolled back as the pruner sweep would do it, and its
			// hold is gone, so the block meets a txid with no record at all: the plain double spend.
			require.NoError(t, f.store.ReleaseSpendLease(ctx, hash, f.attempt, f.attempt))
			require.NoError(t, utxostore.RollBackCreating(ctx, ulogger.NewErrorTestLogger(t), f.store, f.inBlock, f.attempt))

			cleared, err := f.store.ClearCreateFirstHold(ctx, hash, true)
			require.NoError(t, err)
			require.True(t, cleared)
			require.ErrorIs(t, f.store.GetMeta(ctx, hash, &meta.Data{}), errors.ErrTxNotFound, "precondition: nothing is at the txid")

			txMeta, err := f.v.Validate(ctx, f.inBlock, 100, WithCreateConflicting(true))
			require.ErrorIs(t, err, errors.ErrTxConflicting, "the hold that this call's own rollback leaves must not refuse its conflicting create")
			require.NotNil(t, txMeta)
			require.True(t, txMeta.Conflicting)

			stored := &meta.Data{}
			require.NoError(t, f.store.GetMeta(ctx, hash, stored))
			require.True(t, stored.Conflicting, "the transaction is stored as conflicting")
			require.False(t, stored.Creating)
			require.False(t, stored.Hold)

			require.Nil(t, spenderOf(t, f, 0), "the transaction holds no spend of its first input")
			require.Equal(t, f.rival.TxIDChainHash(), spenderOf(t, f, 1), "the spend of the rival is untouched")
		})

		t.Run(name+": a record whose spender may still be at work is left for a retry", func(t *testing.T) {
			f := newFixture(t, name+" live lease", createFirst)
			hash := f.inBlock.TxIDChainHash()

			txMeta, err := f.v.Validate(ctx, f.inBlock, 100, WithCreateConflicting(true))
			require.True(t, errors.IsRetryableError(err), "the block is kept for a retry: %v", err)
			require.False(t, errors.Is(err, errors.ErrTxConflicting), "the tx is not decided: %v", err)
			require.Nil(t, txMeta)

			stored := &meta.Data{}
			require.NoError(t, f.store.GetMeta(ctx, hash, stored))
			require.True(t, stored.Creating, "the record is still the tentative record of its attempt")
			require.False(t, stored.RollingBack, "nothing rolled it back under a live lease")
			require.Equal(t, hash, spenderOf(t, f, 0), "and its spend is still in place")
		})
	}
}
