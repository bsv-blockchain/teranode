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
// (with deleteGone, the record is removed and the error still returned) or stuck is; Unspend
// records the call and returns unspendErr. reads, when set, scripts each GetMeta after the delete:
// readPresent, readGone or readFails.
type unwindFakeStore struct {
	Store

	present    bool
	stuck      bool
	reads      []int
	deleteErr  error
	deleteGone bool
	unspendErr error
	unspent    bool
}

const (
	readPresent = iota + 1
	readGone
	readFails
)

func (s *unwindFakeStore) GetMeta(_ context.Context, _ *chainhash.Hash, _ *meta.Data) error {
	if len(s.reads) > 0 {
		r := s.reads[0]
		s.reads = s.reads[1:]

		switch r {
		case readPresent:
			return nil
		case readFails:
			return errors.NewStorageError("read failed")
		}

		return errors.NewTxNotFoundError("gone")
	}

	if s.present {
		return nil
	}

	return errors.NewTxNotFoundError("gone")
}

func (s *unwindFakeStore) DeleteComplete(_ context.Context, _ *chainhash.Hash) error {
	if !s.stuck && (s.deleteErr == nil || s.deleteGone) {
		s.present = false
	}

	return s.deleteErr
}

func (s *unwindFakeStore) Unspend(_ context.Context, _ []*Spend, _ ...bool) error {
	s.unspent = true

	return s.unspendErr
}

// wrapOnce wraps an error the way a caller's own wrapper type does.
type wrapOnce struct{ err error }

func (w wrapOnce) Error() string { return w.err.Error() }

func (w wrapOnce) Unwrap() error { return w.err }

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
		// noSpends calls with no spends, so nothing is read or reversed after the delete.
		noSpends bool
	}{
		{name: "created, all done", store: unwindFakeStore{present: true}, created: true, unspent: true},
		{name: "spend-only, all done", created: false, unspent: true},
		{name: "created, nothing to reverse", store: unwindFakeStore{present: true}, created: true, noSpends: true},
		{name: "created, unspend fails", store: unwindFakeStore{present: true, unspendErr: unspendErr}, created: true, outcome: UnwindUnspendFailed, unspent: true},
		{name: "spend-only, unspend fails", store: unwindFakeStore{unspendErr: unspendErr}, outcome: UnwindUnspendFailed, unspent: true},
		{name: "residue, unspend fails", store: unwindFakeStore{present: true, deleteErr: deleteErr, deleteGone: true, unspendErr: unspendErr}, created: true, outcome: UnwindUnspendFailed, unspent: true, withDel: true},
		{name: "residue, unspend done", store: unwindFakeStore{present: true, deleteErr: deleteErr, deleteGone: true}, created: true, outcome: UnwindResidue, unspent: true, withDel: true},
		{name: "delete fails, record stays", store: unwindFakeStore{present: true, deleteErr: deleteErr}, created: true, outcome: UnwindDeleteFailed, withDel: true},
		{name: "spend-only, record present", store: unwindFakeStore{present: true}, outcome: UnwindUnownedRecord},
		{name: "record survives a successful delete", store: unwindFakeStore{present: true, stuck: true}, created: true, outcome: UnwindRecordSurvived},
		{name: "delete unverified", store: unwindFakeStore{present: true, reads: []int{readFails, readFails, readFails}}, created: true, outcome: UnwindDeleteUnverified},
		{name: "reappeared before the unspend", store: unwindFakeStore{present: true, reads: []int{readGone, readPresent}}, created: true, outcome: UnwindReappeared},
		{name: "reappeared after residue", store: unwindFakeStore{present: true, deleteErr: deleteErr, deleteGone: true, reads: []int{readGone, readPresent}}, created: true, outcome: UnwindReappeared, withDel: true},
		{name: "spend-only, absence unverified", store: unwindFakeStore{reads: []int{readFails, readFails, readFails}}, outcome: UnwindAbsenceUnverified},
		{name: "absence unverified after residue", store: unwindFakeStore{present: true, deleteErr: deleteErr, deleteGone: true, reads: []int{readGone, readFails, readFails, readFails}}, created: true, outcome: UnwindAbsenceUnverified, withDel: true},
		{name: "a failed read is retried", store: unwindFakeStore{present: true, reads: []int{readFails, readGone, readFails, readGone}}, created: true, unspent: true},
		{name: "the third read still counts", store: unwindFakeStore{present: true, reads: []int{readFails, readFails, readGone, readFails, readFails, readGone}}, created: true, unspent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := tc.store
			hash := chainhash.Hash{0x01}

			spends := []*Spend{{TxID: &hash}}
			if tc.noSpends {
				spends = nil
			}

			err := DeleteCompleteThenUnspend(context.Background(), &s, &hash, spends, tc.created)
			require.Equal(t, tc.unspent, s.unspent, "whether the spends were reversed")

			if tc.outcome == 0 {
				require.NoError(t, err)

				return
			}

			unwindErr, ok := AsUnwindError(err)
			require.True(t, ok, "an *UnwindError: %v", err)
			require.Equal(t, tc.outcome, unwindErr.Outcome)

			wrapped, ok := AsUnwindError(wrapOnce{err})
			require.True(t, ok, "found inside a wrapping error")
			require.Same(t, unwindErr, wrapped)

			if tc.withDel {
				require.ErrorIs(t, unwindErr.DeleteErr, deleteErr)
			} else {
				require.NoError(t, unwindErr.DeleteErr)
			}
		})
	}
}
