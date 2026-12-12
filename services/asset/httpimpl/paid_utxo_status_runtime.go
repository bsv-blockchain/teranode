package httpimpl

import (
	"context"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/go-sdk/auth/brc104"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/bsv-blockchain/go-sdk/wallet/substrates"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"golang.org/x/time/rate"
)

type paidStatusEndpoint struct {
	handler http.Handler
}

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

// Only the wallet's settlement call gets the longer budget. Keep the
// parent deadline for every operation, including reading the response.
type statusWalletWire struct{ substrates.WalletWire }

func (w statusWalletWire) TransmitToWallet(ctx context.Context, frame []byte) ([]byte, error) {
	timeout := 5 * time.Second
	if len(frame) > 0 && substrates.Call(frame[0]) == substrates.CallInternalizeAction {
		timeout = 15 * time.Second
	}
	call, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return w.WalletWire.TransmitToWallet(call, frame)
}

func (h *HTTP) registerPaidUTXOStatus(group *echo.Group, limits []echo.MiddlewareFunc) error {
	price := h.settings.Asset.UTXOStatusPriceSatoshis
	walletURL := h.settings.Asset.UTXOStatusWalletURL
	token := h.settings.Asset.UTXOStatusWalletToken
	dsn := h.settings.Asset.UTXOStatusReceiptsDSN
	if price == settings.UTXOStatusPriceUnset || price == 0 {
		if walletURL != "" || token != "" || dsn != "" {
			return errors.NewConfigurationError("paid UTXO status credentials require a positive price")
		}
		if price == 0 {
			h.logger.Warnf("Free UTXO status is the operator's choice and may be withdrawn")
			budget := rate.NewLimiter(rate.Limit(utxoStatusMaxRecords), utxoStatusMaxRecords)
			group.POST("/utxos/status", h.getUTXOStatuses(budget), limits...)
		}
		return nil
	}
	if price < 0 || uint64(price) > 2100000000000000 || walletURL == "" {
		return errors.NewConfigurationError("paid UTXO status requires a positive satoshi price and wallet URL")
	}
	u, err := url.Parse(walletURL)
	if err != nil || u.User != nil || u.Hostname() == "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return errors.NewConfigurationError("invalid paid UTXO status wallet URL")
	}
	ip := net.ParseIP(u.Hostname())
	local := u.Hostname() == "localhost" || (ip != nil && ip.IsLoopback())
	if !(u.Scheme == "https" || (local && u.Scheme == "http")) || (!local && token == "") {
		return errors.NewConfigurationError("remote paid UTXO status wallet requires HTTPS and a bearer token")
	}
	if dsn == "" {
		return errors.NewConfigurationError("paid UTXO status requires a shared PostgreSQL receipt database")
	}
	poolConfig, err := statusReceiptPoolConfig(dsn)
	if err != nil {
		return err
	}
	if h.settings.ChainCfgParams == nil {
		return errors.NewConfigurationError("paid UTXO status requires an Asset network")
	}
	expected := wallet.NetworkTestnet
	if h.settings.ChainCfgParams.Net == chaincfg.MainNetParams.Net {
		expected = wallet.NetworkMainnet
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	client := &http.Client{Transport: walletBearerTransport{transport, token}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	payee := &substrates.WalletWireTransceiver{Wire: statusWalletWire{substrates.NewHTTPWalletWire("teranode", strings.TrimRight(walletURL, "/"), client)}}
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
	var endpoint atomic.Pointer[paidStatusEndpoint]
	handler := func(c echo.Context) error {
		active := endpoint.Load()
		if active == nil {
			return echo.NewHTTPError(http.StatusServiceUnavailable, "Paid status unavailable")
		}
		active.handler.ServeHTTP(c.Response(), c.Request())
		return nil
	}
	h.e.POST("/.well-known/auth", handler, limits...)
	group.POST("/utxos/status", handler, limits...)

	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	h.closePaidUTXOStatus = func() { stop(); <-done }
	go func() {
		defer close(done)
		defer transport.CloseIdleConnections()
		const retryInterval = 5 * time.Second
		for ctx.Err() == nil {
			attempt, cancel := context.WithTimeout(ctx, 10*time.Second)
			store, err := h.connectPaidUTXOStatus(attempt, payee, expected, poolConfig)
			cancel()
			if err == nil {
				defer store.Close()
				defer endpoint.Store(nil)
				endpoint.Store(&paidStatusEndpoint{newPaidUTXOStatusHandler(payee, price, store, next, maxRecords)})
				h.logger.Infof("Paid UTXO status is ready")
				<-ctx.Done()
				return
			}
			if ctx.Err() == nil {
				h.logger.Warnf("Paid UTXO status is unavailable: %s", err)
			}
			timer := time.NewTimer(retryInterval)
			select {
			case <-ctx.Done():
				timer.Stop()
			case <-timer.C:
			}
		}
	}()
	return nil
}

func (h *HTTP) connectPaidUTXOStatus(ctx context.Context, payee wallet.Interface, expected wallet.Network, poolConfig *pgxpool.Config) (*postgresStatusReceipts, error) {
	identity, err := payee.GetPublicKey(ctx, wallet.GetPublicKeyArgs{IdentityKey: true}, "")
	if err != nil || identity == nil || identity.PublicKey == nil {
		return nil, errors.NewServiceUnavailableError("unable to obtain paid UTXO status wallet public identity")
	}
	network, err := payee.GetNetwork(ctx, nil, "")
	if err != nil || network == nil {
		return nil, errors.NewServiceUnavailableError("unable to establish paid UTXO status wallet network")
	}
	if network.Network != expected {
		return nil, errors.NewConfigurationError("paid UTXO status wallet and asset networks differ")
	}
	return openStatusReceipts(ctx, poolConfig, h.logger)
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
