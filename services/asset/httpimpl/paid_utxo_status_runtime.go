package httpimpl

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/go-sdk/auth/brc104"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/bsv-blockchain/go-sdk/wallet/substrates"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
)

type walletBearerTransport struct {
	http.RoundTripper
	token string
}

func (t walletBearerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	req := r.Clone(r.Context())
	if t.token != "" {
		req.Header.Set("Authorization", "Bearer "+t.token)
	}
	resp, err := t.RoundTripper.RoundTrip(req)
	if err == nil {
		// Wallet operations on this route return keys, signatures or one
		// label-filtered action. Bound a misconfigured wallet response.
		resp.Body = http.MaxBytesReader(nil, resp.Body, 1<<20)
	}
	return resp, err
}

func (h *HTTP) registerPaidUTXOStatus(group *echo.Group, limits []echo.MiddlewareFunc) error {
	price := h.settings.Asset.UTXOStatusPriceSatoshis
	walletURL := h.settings.Asset.UTXOStatusWalletURL
	token := os.Getenv("TERANODE_UTXO_STATUS_WALLET_TOKEN")
	dsn := os.Getenv("TERANODE_UTXO_STATUS_RECEIPTS_DSN")
	if price == settings.UTXOStatusPriceUnset || price == 0 {
		if walletURL != "" || token != "" || dsn != "" {
			return errors.New("paid UTXO status credentials require a positive price")
		}
		if price == 0 {
			h.logger.Warnf("Free UTXO status is the operator's choice and may be withdrawn")
			group.POST("/utxos/status", h.GetUTXOStatuses(), limits...)
		}
		return nil
	}
	if price < 0 || uint64(price) > 2100000000000000 || walletURL == "" {
		return errors.New("paid UTXO status requires a positive satoshi price and wallet URL")
	}
	u, err := url.Parse(walletURL)
	if err != nil || u.User != nil || u.Hostname() == "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return errors.New("invalid paid UTXO status wallet URL")
	}
	ip := net.ParseIP(u.Hostname())
	local := u.Hostname() == "localhost" || (ip != nil && ip.IsLoopback())
	if !(u.Scheme == "https" || (local && u.Scheme == "http")) || (!local && token == "") {
		return errors.New("remote paid UTXO status wallet requires HTTPS and a bearer token")
	}
	if dsn == "" {
		return errors.New("paid UTXO status requires a shared PostgreSQL receipt database")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	client := &http.Client{Transport: walletBearerTransport{transport, token}, Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	payee := &substrates.WalletWireTransceiver{Wire: substrates.NewHTTPWalletWire("teranode", strings.TrimRight(walletURL, "/"), client)}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	identity, err := payee.GetPublicKey(ctx, wallet.GetPublicKeyArgs{IdentityKey: true}, "")
	if err != nil || identity == nil || identity.PublicKey == nil {
		transport.CloseIdleConnections()
		return errors.New("unable to obtain paid UTXO status wallet public identity")
	}
	network, err := payee.GetNetwork(ctx, nil, "")
	if err != nil || network == nil || h.settings.ChainCfgParams == nil {
		transport.CloseIdleConnections()
		return errors.New("unable to establish paid UTXO status wallet network")
	}
	expected := wallet.NetworkTestnet
	if h.settings.ChainCfgParams.Net == chaincfg.MainNetParams.Net {
		expected = wallet.NetworkMainnet
	}
	if network.Network != expected {
		transport.CloseIdleConnections()
		return errors.New("paid UTXO status wallet and asset networks differ")
	}
	store, err := openStatusReceipts(ctx, dsn)
	if err != nil {
		transport.CloseIdleConnections()
		return err
	}
	h.closePaidUTXOStatus = func() { transport.CloseIdleConnections(); store.Close() }
	lookup := h.GetUTXOStatuses()
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c := h.e.NewContext(r, w)
		if err := lookup(c); err != nil {
			h.e.HTTPErrorHandler(err, c)
		}
	})
	maxRecords := utxoStatusMaxRecords
	if configured := h.settings.Asset.MaxBatchRecords; configured > 0 {
		maxRecords = min(maxRecords, configured)
	}
	if configured := h.settings.Asset.MaxBatchResponseBytes; configured > 0 {
		maxRecords = int(min(int64(maxRecords), configured/utxoStatusRecordMaxBytes))
	}
	handler := echo.WrapHandler(newPaidUTXOStatusHandler(payee, price, store, next, maxRecords))
	h.e.POST("/.well-known/auth", handler, limits...)
	group.POST("/utxos/status", handler, limits...)
	return nil
}

func paidStatusCORS(origins []string) middleware.CORSConfig {
	c := assetCORSConfig(origins)
	auth := []string{brc104.HeaderVersion, brc104.HeaderIdentityKey, brc104.HeaderNonce, brc104.HeaderYourNonce, brc104.HeaderSignature, brc104.HeaderRequestID, brc104.HeaderMessageType, brc104.HeaderRequestedCertificates}
	c.AllowHeaders = append(c.AllowHeaders, auth...)
	c.AllowHeaders = append(c.AllowHeaders, "X-BSV-Payment")
	c.ExposeHeaders = append(c.ExposeHeaders, auth...)
	c.ExposeHeaders = append(c.ExposeHeaders, "X-BSV-Payment-Version", "X-BSV-Payment-Satoshis-Required", "X-BSV-Payment-Derivation-Prefix", "X-BSV-Payment-Satoshis-Paid", paidStatusObservedAt)
	return c
}
