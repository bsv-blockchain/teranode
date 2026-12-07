package httpimpl

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/bsv-blockchain/go-sdk/wallet/serializer"
	"github.com/bsv-blockchain/go-sdk/wallet/substrates"
	"github.com/bsv-blockchain/teranode/services/asset/repository"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/require"
)

func TestRegisterPaidUTXOStatus(t *testing.T) {
	t.Setenv("TERANODE_UTXO_STATUS_RECEIPTS_DSN", "")
	t.Setenv("TERANODE_UTXO_STATUS_WALLET_TOKEN", "")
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
	for _, secret := range []string{"TERANODE_UTXO_STATUS_WALLET_TOKEN", "TERANODE_UTXO_STATUS_RECEIPTS_DSN"} {
		t.Run(secret, func(t *testing.T) {
			t.Setenv(secret, "fixture")
			h, err := New(ulogger.TestLogger{}, &settings.Settings{Asset: settings.AssetSettings{APIPrefix: "/api/v1"}}, &repository.Repository{}, nil)
			require.ErrorContains(t, err, "credentials require a positive price")
			require.Nil(t, h)
		})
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
	t.Setenv("TERANODE_UTXO_STATUS_RECEIPTS_DSN", store.pool.Config().ConnString())
	t.Setenv("TERANODE_UTXO_STATUS_WALLET_TOKEN", "fixture-only")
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
	cfg := &settings.Settings{ChainCfgParams: &chaincfg.MainNetParams, Asset: settings.AssetSettings{APIPrefix: "/api/v1", UTXOStatusPriceSatoshis: 7, UTXOStatusWalletURL: backend.URL}}
	h, err := New(ulogger.TestLogger{}, cfg, &repository.Repository{}, nil)
	require.ErrorContains(t, err, "wallet and asset networks differ")
	require.Nil(t, h)
	cfg.ChainCfgParams = &chaincfg.TestNetParams
	h, err = New(ulogger.TestLogger{}, cfg, &repository.Repository{}, nil)
	require.NoError(t, err)
	require.NotNil(t, h.closePaidUTXOStatus)
	rec := httptest.NewRecorder()
	h.e.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/utxos/status", nil))
	require.Equal(t, http.StatusUnauthorized, rec.Code, rec.Body.String())
	for _, path := range []string{"/api/v1/utxos/status", "/.well-known/auth"} {
		found := false
		for _, r := range h.e.Routes() {
			if r.Method == http.MethodPost && r.Path == path {
				found = true
			}
		}
		require.True(t, found, path)
	}
	require.NoError(t, h.Stop(t.Context()))
}
