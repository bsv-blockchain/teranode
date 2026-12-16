package httpimpl

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/bsv-blockchain/go-sdk/wallet/serializer"
	"github.com/bsv-blockchain/go-sdk/wallet/substrates"
	"github.com/bsv-blockchain/teranode/services/asset/repository"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/require"
)

type deadlineProbe struct{ timeout time.Duration }

func (p *deadlineProbe) TransmitToWallet(ctx context.Context, _ []byte) ([]byte, error) {
	end, _ := ctx.Deadline()
	p.timeout = time.Until(end)
	return nil, nil
}

func TestPaidStatusWalletDeadlines(t *testing.T) {
	probe := &deadlineProbe{}
	wire := statusWalletWire{probe}
	for _, tc := range []struct {
		call  substrates.Call
		limit time.Duration
	}{
		{substrates.CallInternalizeAction, 15 * time.Second},
		{substrates.CallListActions, 5 * time.Second},
		{substrates.CallGetPublicKey, 5 * time.Second},
	} {
		_, err := wire.TransmitToWallet(t.Context(), []byte{byte(tc.call)})
		require.NoError(t, err)
		require.InDelta(t, tc.limit.Seconds(), probe.timeout.Seconds(), 0.5)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, err := wire.TransmitToWallet(ctx, []byte{byte(substrates.CallInternalizeAction)})
	require.NoError(t, err)
	require.LessOrEqual(t, probe.timeout, time.Second)
}

func TestRegisterPaidUTXOStatus(t *testing.T) {
	for _, tc := range []struct {
		name      string
		price     int
		address   string
		errorPart string
	}{
		{"unset route", settings.UTXOStatusPriceUnset, "", ""},
		{"explicit free route", 0, "", ""},
		{"wallet missing", 1, "", "positive satoshi price and wallet URL"},
		{"free price", 0, "http://127.0.0.1:3321", "credentials require a positive price"},
		{"negative", settings.UTXOStatusPriceUnset - 1, "http://127.0.0.1:3321", "positive satoshi price and wallet URL"},
		{"credential in URL", 1, "https://bad:secret@example.invalid", "invalid paid UTXO status wallet URL"},
		{"remote plaintext", 1, "http://example.invalid", "requires HTTPS and a bearer token"},
		{"remote token missing", 1, "https://example.invalid", "requires HTTPS and a bearer token"},
		{"receipts missing", 1, "http://127.0.0.1:3321", "shared PostgreSQL receipt"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &settings.Settings{Asset: settings.AssetSettings{APIPrefix: "/api/v1", UTXOStatusPriceSatoshis: tc.price, UTXOStatusWalletURL: tc.address}}
			h, err := New(ulogger.TestLogger{}, cfg, &repository.Repository{}, nil)
			if tc.errorPart != "" {
				require.ErrorContains(t, err, tc.errorPart)
				require.Nil(t, h)
				return
			}
			require.NoError(t, err)
			rec := httptest.NewRecorder()
			h.e.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/utxos/status", nil))
			if tc.price == settings.UTXOStatusPriceUnset {
				for _, route := range h.e.Routes() {
					require.False(t, route.Method == http.MethodPost && route.Path == "/api/v1/utxos/status")
				}
			} else {
				require.Equal(t, http.StatusBadRequest, rec.Code)
				require.Contains(t, rec.Body.String(), "request body is empty")
			}
			rec = httptest.NewRecorder()
			h.e.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/.well-known/auth", nil))
			require.Equal(t, http.StatusMethodNotAllowed, rec.Code)
			require.NoError(t, h.Stop(t.Context()))
		})
	}
	for _, asset := range []settings.AssetSettings{{UTXOStatusWalletToken: "fixture"}, {UTXOStatusReceiptsDSN: "fixture"}} {
		h, err := New(ulogger.TestLogger{}, &settings.Settings{Asset: asset}, &repository.Repository{}, nil)
		require.ErrorContains(t, err, "credentials require a positive price")
		require.Nil(t, h)
	}
	c := paidStatusCORS(nil)
	require.Contains(t, c.AllowHeaders, "X-BSV-Payment")
	require.Contains(t, c.ExposeHeaders, paidStatusObservedAt)
	require.NotContains(t, assetCORSConfig(nil).AllowHeaders, "X-BSV-Payment")
}

// Exercise the same configured HTTP WalletWire client and PostgreSQL pool used
// by the Asset server. Keys, wallets and the test database stay on loopback.
func TestPaidStatusRuntimeWalletAndReceipts(t *testing.T) {
	dsn := os.Getenv("TERANODE_TEST_UTXO_STATUS_RECEIPTS_DSN")
	store := newPaidStatusTestStore(t, dsn)
	var ready atomic.Bool
	var unavailable atomic.Bool
	payee := wallet.NewTestWalletForRandomKey(t)
	payee.OnGetNetwork().ReturnSuccess(&wallet.GetNetworkResult{Network: wallet.NetworkTestnet})
	wire := substrates.NewWalletWireProcessor(payee)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fixture-only" {
			w.WriteHeader(401)
			return
		}
		code, ok := map[string]substrates.Call{"/getNetwork": substrates.CallGetNetwork, "/getPublicKey": substrates.CallGetPublicKey}[r.URL.Path]
		if !ok {
			w.WriteHeader(404)
			return
		}
		if !ready.Load() && code == substrates.CallGetNetwork {
			unavailable.Store(true)
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		data, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(400)
			return
		}
		frame := serializer.WriteRequestFrame(serializer.RequestFrame{Call: byte(code), Originator: r.Header.Get("Origin"), Params: data})
		reply, err := wire.TransmitToWallet(r.Context(), frame)
		if err != nil {
			w.WriteHeader(500)
			return
		}
		_, _ = w.Write(reply)
	}))
	t.Cleanup(backend.Close)
	cfg := &settings.Settings{ChainCfgParams: &chaincfg.TestNetParams, Asset: settings.AssetSettings{
		APIPrefix: "/api/v1", EnforcePostAuth: true, UTXOStatusPriceSatoshis: 7, UTXOStatusWalletURL: backend.URL,
		UTXOStatusWalletToken: "fixture-only", UTXOStatusReceiptsDSN: store.pool.Config().ConnString(),
	}}
	// Empty RPC credentials disable the dashboard check, even with EnforcePostAuth.
	cfg.RPC = settings.RPCSettings{RPCUser: "bitcoin", RPCPass: "bitcoin"}
	h, err := New(ulogger.TestLogger{}, cfg, &repository.Repository{}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, h.Stop(context.Background())) })
	require.NotNil(t, h.closePaidUTXOStatus)
	wrongNetwork, err := h.connectPaidUTXOStatus(t.Context(), payee, wallet.NetworkMainnet, store.pool.Config())
	require.ErrorContains(t, err, "wallet and asset networks differ")
	require.Nil(t, wrongNetwork)
	require.Eventually(t, unavailable.Load, 3*time.Second, 20*time.Millisecond)
	rec := httptest.NewRecorder()
	h.e.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/utxos/status", nil))
	require.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())
	rec = httptest.NewRecorder()
	h.e.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/utxos/json", nil))
	require.Equal(t, http.StatusUnauthorized, rec.Code)
	rec = httptest.NewRecorder()
	h.e.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	ready.Store(true)
	require.Eventually(t, func() bool {
		rec := httptest.NewRecorder()
		h.e.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/utxos/status", nil))
		return rec.Code == http.StatusUnauthorized
	}, 8*time.Second, 20*time.Millisecond)
	for _, path := range []string{"/api/v1/utxos/status", "/.well-known/auth"} {
		found := false
		for _, r := range h.e.Routes() {
			if r.Method == http.MethodPost && r.Path == path {
				found = true
			}
		}
		require.True(t, found, path)
	}
}
