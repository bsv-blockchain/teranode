package httpimpl

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	authhttp "github.com/bsv-blockchain/go-sdk/auth/clients/authhttp"
	sdkAuth "github.com/bsv-blockchain/go-sdk/auth/utils"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/template/p2pkh"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/stretchr/testify/require"
)

func TestPaidStatusWalletAcceptanceRecovery(t *testing.T) {
	id := chainhash.Hash{42}
	binding := &receiptAttempt{txid: id.String(), label: "utxo-status-receipt-test"}
	ctx := context.WithValue(t.Context(), receiptAttemptKey{}, binding)
	payee := wallet.NewTestWalletForRandomKey(t)
	var rows wallet.ListActionsResult
	payee.OnListActions().Do(func(_ context.Context, a wallet.ListActionsArgs, _ string) (*wallet.ListActionsResult, error) {
		require.Equal(t, []string{binding.label}, a.Labels)
		require.NotNil(t, a.IncludeLabels)
		require.True(t, *a.IncludeLabels)
		require.EqualValues(t, 1, *a.Limit)
		return &rows, nil
	})
	calls := 0
	lost := context.DeadlineExceeded
	committed := true
	payee.OnInternalizeAction().Do(func(_ context.Context, args wallet.InternalizeActionArgs, _ string) (*wallet.InternalizeActionResult, error) {
		calls++
		require.Equal(t, []string{binding.label}, args.Labels)
		if committed {
			rows = wallet.ListActionsResult{TotalActions: 1, Actions: []wallet.Action{{Txid: id, Status: wallet.ActionStatusUnproven, Labels: args.Labels}}}
		}
		return nil, lost
	})
	w := receiptWallet{payee}
	_, err := w.InternalizeAction(t.Context(), wallet.InternalizeActionArgs{}, "")
	require.ErrorContains(t, err, "missing paid request binding")
	reply, err := w.InternalizeAction(ctx, wallet.InternalizeActionArgs{}, "")
	require.NoError(t, err)
	require.True(t, reply.Accepted, "recover from the lost ACK in the same request")
	require.False(t, binding.uncertain)
	reply, err = w.InternalizeAction(ctx, wallet.InternalizeActionArgs{}, "")
	require.NoError(t, err)
	require.True(t, reply.Accepted)
	require.Equal(t, 1, calls)

	// A mislabeled, outgoing, different, or unaccepted wallet transaction
	// cannot stand in for the original accepted remittance.
	committed = false
	saved := rows.Actions[0]
	for _, change := range []func(*wallet.Action){
		func(a *wallet.Action) { a.Labels = nil },
		func(a *wallet.Action) { a.IsOutgoing = true },
		func(a *wallet.Action) { a.Txid = chainhash.Hash{99} },
		func(a *wallet.Action) { a.Status = wallet.ActionStatusUnsigned },
	} {
		rows.Actions[0] = saved
		binding.uncertain = false
		change(&rows.Actions[0])
		reply, err = w.InternalizeAction(ctx, wallet.InternalizeActionArgs{}, "")
		require.ErrorIs(t, err, errStatusUncertain)
		require.True(t, binding.uncertain)
		require.Nil(t, reply)
	}
	payee.OnListActions().Do(func(context.Context, wallet.ListActionsArgs, string) (*wallet.ListActionsResult, error) {
		return nil, errors.NewError("wallet offline")
	})
	_, err = w.InternalizeAction(ctx, wallet.InternalizeActionArgs{}, "")
	require.ErrorContains(t, err, "unable to reconcile")
	require.Equal(t, 5, calls)
	response := httptest.NewRecorder()
	writePaidStatusResponse(response, paidStatusResponse{}, errStatusUncertain, 7)
	require.Equal(t, http.StatusServiceUnavailable, response.Code)
	require.Empty(t, response.Header().Get("X-BSV-Payment-Satoshis-Paid"))
}

func TestPaidStatusQuoteBindingAndExpiry(t *testing.T) {
	payee := receiptWallet{wallet.NewTestWalletForRandomKey(t)}
	ctx := context.WithValue(t.Context(), paidStatusChallengeKey{}, "original")
	self := wallet.Counterparty{Type: wallet.CounterpartyTypeSelf}
	prefix, err := sdkAuth.CreateNonce(ctx, payee, self)
	require.NoError(t, err)
	valid, err := sdkAuth.VerifyNonce(ctx, prefix, payee, self)
	require.NoError(t, err)
	require.True(t, valid)
	other := context.WithValue(t.Context(), paidStatusChallengeKey{}, "different")
	valid, err = sdkAuth.VerifyNonce(other, prefix, payee, self)
	require.NoError(t, err)
	require.False(t, valid)
	raw, err := base64.StdEncoding.DecodeString(prefix)
	require.NoError(t, err)
	args := wallet.VerifyHMACArgs{EncryptionArgs: wallet.EncryptionArgs{ProtocolID: wallet.Protocol{SecurityLevel: wallet.SecurityLevelEveryApp, Protocol: "server hmac"}, Counterparty: self}, Data: raw[:16]}
	copy(args.HMAC[:], raw[16:])
	expired, err := payee.verifyStatusHMAC(ctx, args, "", time.Now().Add(2*paidStatusEpoch))
	require.NoError(t, err)
	require.False(t, expired.Valid)
}

func TestPaidStatusRemittanceOutput(t *testing.T) {
	payee, payer := wallet.NewTestWalletForRandomKey(t), wallet.NewTestWalletForRandomKey(t)
	identity, err := payer.GetPublicKey(t.Context(), wallet.GetPublicKeyArgs{IdentityKey: true}, "")
	require.NoError(t, err)
	const prefix, suffix = "dGVzdA==", "c3VmZml4"
	self := true
	key, err := payee.GetPublicKey(t.Context(), wallet.GetPublicKeyArgs{EncryptionArgs: wallet.EncryptionArgs{
		ProtocolID:   wallet.Protocol{SecurityLevel: wallet.SecurityLevelEveryAppAndCounterparty, Protocol: "3241645161d8"},
		Counterparty: wallet.Counterparty{Type: wallet.CounterpartyTypeOther, Counterparty: identity.PublicKey}, KeyID: prefix + " " + suffix}, ForSelf: &self}, "")
	require.NoError(t, err)
	addr, err := script.NewAddressFromPublicKey(key.PublicKey, true)
	require.NoError(t, err)
	recipient, err := p2pkh.Lock(addr)
	require.NoError(t, err)
	other, err := script.NewFromHex("51")
	require.NoError(t, err)
	for _, tc := range []struct {
		name      string
		satoshis  uint64
		lock      *script.Script
		rejection string
	}{
		{"quoted payment", 7, recipient, ""},
		{"underpaid", 6, recipient, "Insufficient payment"},
		{"unfunded", 1001, recipient, "Unfunded payment"},
		{"wrong recipient", 7, other, "Incorrect payment recipient"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx, raw := fixtureRemittance(t, tc.satoshis, tc.lock)

			data, err := json.Marshal(map[string]any{"derivationPrefix": prefix, "derivationSuffix": suffix, "transaction": raw})
			require.NoError(t, err)
			response := httptest.NewRecorder()
			accepted := verifiedStatusPayment(response, t.Context(), string(data), payee, identity.PublicKey, 7)
			if tc.rejection != "" {
				require.Nil(t, accepted)
				require.Equal(t, http.StatusBadRequest, response.Code)
				require.Contains(t, response.Body.String(), tc.rejection)
				return
			}
			require.NotNil(t, accepted)
			require.Equal(t, tx.TxID(), accepted.TxID())
		})
	}
}

func fixtureRemittance(t *testing.T, sats uint64, recipient *script.Script) (*transaction.Transaction, []byte) {
	t.Helper()
	unlock := script.Script{0x51}
	source := transaction.NewTransaction()
	source.AddOutput(&transaction.TransactionOutput{Satoshis: 1000, LockingScript: &unlock})
	tx := transaction.NewTransaction()
	tx.AddInputFromTx(source, 0, nil)
	tx.Inputs[0].UnlockingScript = &unlock
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: sats, LockingScript: recipient})
	raw, err := tx.AtomicBEEF(true)
	require.NoError(t, err)
	return tx, raw
}

// A standard reference client must be able to buy the result on a Go-only CI
// runner. Wallet keys and source transactions in this test never leave loopback.
func TestPaidStatusGoAuthFetch(t *testing.T) {
	for _, tc := range []struct {
		name string
		code int
	}{
		{"wallet accepts", http.StatusOK},
		{"wallet rejects", http.StatusBadRequest},
		{"wallet times out without confirming", http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payer, payee := wallet.NewTestWalletForRandomKey(t), wallet.NewTestWalletForRandomKey(t)
			payer.OnGetNetwork().ReturnSuccess(&wallet.GetNetworkResult{Network: wallet.NetworkTestnet})
			payer.OnCreateAction().Do(func(_ context.Context, a wallet.CreateActionArgs, _ string) (*wallet.CreateActionResult, error) {
				require.Len(t, a.Outputs, 1)
				require.EqualValues(t, 7, a.Outputs[0].Satoshis)
				lock := script.Script(a.Outputs[0].LockingScript)
				tx, raw := fixtureRemittance(t, a.Outputs[0].Satoshis, &lock)
				return &wallet.CreateActionResult{Txid: *tx.TxID(), Tx: raw}, nil
			})
			payee.OnListActions().ReturnSuccess(&wallet.ListActionsResult{})
			payee.OnInternalizeAction().Do(func(context.Context, wallet.InternalizeActionArgs, string) (*wallet.InternalizeActionResult, error) {
				if tc.code == http.StatusServiceUnavailable {
					return nil, context.DeadlineExceeded
				}
				return &wallet.InternalizeActionResult{Accepted: tc.code == http.StatusOK}, nil
			})
			var reads atomic.Int64
			lookup := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				reads.Add(1)
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, "{}")
			})
			receipts := &authFetchTestReceipts{rows: make(map[string]authFetchTestReceipt)}
			server := httptest.NewServer(newPaidUTXOStatusHandler(payee, 7, receipts, lookup))
			t.Cleanup(server.Close)
			client := authhttp.New(payer, authhttp.WithoutLogging(), authhttp.WithHttpClient(server.Client()))
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			r, err := client.Fetch(ctx, server.URL+"/api/v1/utxos/status", &authhttp.SimplifiedFetchRequestOptions{Method: http.MethodPost, Headers: map[string]string{"content-type": "application/octet-stream"}, Body: make([]byte, utxosRequestRecordSize)})
			require.NoError(t, err)
			defer func() { _ = r.Body.Close() }()
			require.Equal(t, tc.code, r.StatusCode)
			if tc.code == http.StatusOK {
				require.Equal(t, "7", r.Header.Get("X-BSV-Payment-Satoshis-Paid"))
				require.NotEmpty(t, r.Header.Get(paidStatusObservedAt))
				require.EqualValues(t, 1, reads.Load())
			} else {
				require.Empty(t, r.Header.Get("X-BSV-Payment-Satoshis-Paid"))
				require.Zero(t, reads.Load())
				receipts.mu.Lock()
				defer receipts.mu.Unlock()
				require.Empty(t, receipts.rows)
			}
		})
	}
}

// An over-limit batch is refused before the payment middleware quotes a price,
// so the payer is never asked to pay and the lookup never runs.
func TestPaidStatusRejectsOverLimitBatchBeforePayment(t *testing.T) {
	payer, payee := wallet.NewTestWalletForRandomKey(t), wallet.NewTestWalletForRandomKey(t)
	payer.OnGetNetwork().ReturnSuccess(&wallet.GetNetworkResult{Network: wallet.NetworkTestnet})
	var paid atomic.Int64
	payer.OnCreateAction().Do(func(_ context.Context, a wallet.CreateActionArgs, _ string) (*wallet.CreateActionResult, error) {
		paid.Add(1)
		lock := script.Script(a.Outputs[0].LockingScript)
		tx, raw := fixtureRemittance(t, a.Outputs[0].Satoshis, &lock)
		return &wallet.CreateActionResult{Txid: *tx.TxID(), Tx: raw}, nil
	})
	payee.OnListActions().ReturnSuccess(&wallet.ListActionsResult{})
	payee.OnInternalizeAction().ReturnSuccess(&wallet.InternalizeActionResult{Accepted: true})
	var reads atomic.Int64
	lookup := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		reads.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, "{}")
	})
	receipts := &authFetchTestReceipts{rows: make(map[string]authFetchTestReceipt)}
	server := httptest.NewServer(newPaidUTXOStatusHandler(payee, 7, receipts, lookup, 1))
	t.Cleanup(server.Close)
	client := authhttp.New(payer, authhttp.WithoutLogging(), authhttp.WithHttpClient(server.Client()))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	r, err := client.Fetch(ctx, server.URL+"/api/v1/utxos/status", &authhttp.SimplifiedFetchRequestOptions{Method: http.MethodPost, Headers: map[string]string{"content-type": "application/octet-stream"}, Body: make([]byte, 2*utxosRequestRecordSize)})
	require.NoError(t, err)
	defer func() { _ = r.Body.Close() }()
	require.Equal(t, http.StatusRequestEntityTooLarge, r.StatusCode)
	require.Zero(t, paid.Load())
	require.Zero(t, reads.Load())
}

func TestPaidStatusUsesReceiptStoreFreshness(t *testing.T) {
	// The receipt store checked this observation against its own clock. A
	// replica with a different local clock must still send the result.
	response := httptest.NewRecorder()
	observed := time.Now().Add(-time.Minute)
	writePaidStatusResponse(response, paidStatusResponse{
		Status: http.StatusOK, Body: []byte("{}"), CreatedAt: observed,
	}, nil, 7)

	require.Equal(t, http.StatusOK, response.Code)
	require.Equal(t, "{}", response.Body.String())
	require.Equal(t, strconv.FormatInt(observed.UnixMilli(), 10), response.Header().Get(paidStatusObservedAt))
	require.Equal(t, "7", response.Header().Get("X-BSV-Payment-Satoshis-Paid"))
}
