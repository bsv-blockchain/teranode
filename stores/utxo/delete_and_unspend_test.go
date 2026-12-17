package utxo

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/stretchr/testify/require"
)

// unwindFakeStore holds one record or none. DeleteComplete removes it unless deleteErr is set
// (with deleteGone, the record is removed and the error still returned); Unspend records the call
// and returns unspendErr.
type unwindFakeStore struct {
	Store

	present    bool
	deleteErr  error
	deleteGone bool
	unspendErr error
	unspent    bool
}

func (s *unwindFakeStore) GetMeta(_ context.Context, _ *chainhash.Hash, _ *meta.Data) error {
	if s.present {
		return nil
	}

	return errors.NewTxNotFoundError("gone")
}

func (s *unwindFakeStore) DeleteComplete(_ context.Context, _ *chainhash.Hash) error {
	if s.deleteErr == nil || s.deleteGone {
		s.present = false
	}

	return s.deleteErr
}

func (s *unwindFakeStore) Unspend(_ context.Context, _ []*Spend, _ ...bool) error {
	s.unspent = true

	return s.unspendErr
}

// The stepwise unwind reverses the spends only once the record is provably gone, and names a
// failed reversal UnwindUnspendFailed, carrying a delete error that left only residue.
func TestDeleteCompleteThenUnspendOutcomes(t *testing.T) {
	deleteErr := errors.NewStorageError("cascade failed")
	unspendErr := errors.NewStorageError("unspend failed")

	for _, tc := range []struct {
		name    string
		store   unwindFakeStore
		created bool
		outcome UnwindOutcome // 0: nil error
		unspent bool
		withDel bool
	}{
		{name: "created, all done", store: unwindFakeStore{present: true}, created: true, unspent: true},
		{name: "spend-only, all done", created: false, unspent: true},
		{name: "created, unspend fails", store: unwindFakeStore{present: true, unspendErr: unspendErr}, created: true, outcome: UnwindUnspendFailed, unspent: true},
		{name: "spend-only, unspend fails", store: unwindFakeStore{unspendErr: unspendErr}, outcome: UnwindUnspendFailed, unspent: true},
		{name: "residue, unspend fails", store: unwindFakeStore{present: true, deleteErr: deleteErr, deleteGone: true, unspendErr: unspendErr}, created: true, outcome: UnwindUnspendFailed, unspent: true, withDel: true},
		{name: "residue, unspend done", store: unwindFakeStore{present: true, deleteErr: deleteErr, deleteGone: true}, created: true, outcome: UnwindResidue, unspent: true, withDel: true},
		{name: "delete fails, record stays", store: unwindFakeStore{present: true, deleteErr: deleteErr}, created: true, outcome: UnwindDeleteFailed, withDel: true},
		{name: "spend-only, record present", store: unwindFakeStore{present: true}, outcome: UnwindUnownedRecord},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := tc.store
			hash := chainhash.Hash{0x01}

			err := DeleteCompleteThenUnspend(context.Background(), &s, &hash, []*Spend{{TxID: &hash}}, tc.created)
			require.Equal(t, tc.unspent, s.unspent, "whether the spends were reversed")

			if tc.outcome == 0 {
				require.NoError(t, err)

				return
			}

			unwindErr, ok := AsUnwindError(err)
			require.True(t, ok, "an *UnwindError: %v", err)
			require.Equal(t, tc.outcome, unwindErr.Outcome)

			if tc.withDel {
				require.ErrorIs(t, unwindErr.DeleteErr, deleteErr)
			} else {
				require.NoError(t, unwindErr.DeleteErr)
			}
		})
	}
}
