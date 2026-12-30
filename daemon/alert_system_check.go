package daemon

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/http"
	"net/url"
	"strings"
	"syscall"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/urlutil"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
)

// alertHealthPath answers 200 only in a process whose alert service has checked its config and
// store. Generic liveness does not prove that: any Teranode daemon answers it.
const alertHealthPath = "/health/alert"

// alertSystemPollInterval is how often checkAlertSystem retries the alert system's health
// endpoint. It is a variable so tests can shorten it.
var alertSystemPollInterval = 2 * time.Second

// checkAlertSystem makes the alert system mandatory for the blockchain service: it returns an
// error, and the blockchain service must not start, unless the alert service runs in this
// process or answers alertHealthPath on alert_healthAddress within alert_startupTimeout.
//
// It does not wait for the alert service's readiness. That depends on the blockchain service,
// so waiting for it before starting the blockchain service would never finish.
func checkAlertSystem(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, alertInProcess bool) error {
	if alertInProcess {
		return nil
	}

	if !tSettings.BlockChain.RequireAlertSystem {
		logger.Warnf("[Alert] blockchain_requireAlertSystem is false, starting the blockchain service without checking the alert system")
		return nil
	}

	address := strings.TrimRight(tSettings.Alert.HealthAddress, "/")
	if address == "" {
		return errors.NewConfigurationError("the alert system is required but does not run in this process and alert_healthAddress is not set: start it here with -alert=1, set alert_healthAddress, or set blockchain_requireAlertSystem=false")
	}

	u, err := url.Parse(address)
	if err != nil {
		return errors.NewConfigurationError("alert_healthAddress %q is not a valid URL", urlutil.RedactString(address), urlutil.ParseErrorReason(err))
	}

	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return errors.NewConfigurationError("alert_healthAddress %q must be an http:// or https:// URL with a host", urlutil.RedactString(address))
	}

	if u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return errors.NewConfigurationError("alert_healthAddress %q must have no path, query or fragment: give the health listener's scheme, host and port only", urlutil.RedactString(address))
	}

	healthURL := address + alertHealthPath
	timeout := tSettings.Alert.StartupTimeout
	if timeout <= 0 {
		return errors.NewConfigurationError("alert_startupTimeout must be positive, got %s", timeout)
	}

	logger.Infof("[Alert] waiting up to %s for the alert system at %s", timeout, urlutil.RedactString(healthURL))

	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	client := &http.Client{Timeout: alertSystemPollInterval}
	ticker := time.NewTicker(alertSystemPollInterval)

	defer ticker.Stop()

	var lastErr error

	for {
		err = probeAlertHealth(waitCtx, client, healthURL)
		if err == nil {
			logger.Infof("[Alert] alert system is up at %s", urlutil.RedactString(healthURL))
			return nil
		}

		// A probe cut short by the deadline would hide why the earlier ones failed.
		if lastErr == nil || waitCtx.Err() == nil {
			lastErr = err
		}

		select {
		case <-waitCtx.Done():
			if ctx.Err() != nil {
				return errors.NewContextCanceledError("stopped waiting for the alert system at %s", urlutil.RedactString(healthURL), ctx.Err())
			}

			return errors.NewServiceUnavailableError("the alert system at %s did not answer within alert_startupTimeout (%s), not starting the blockchain service", urlutil.RedactString(healthURL), timeout, lastErr)
		case <-ticker.C:
		}
	}
}

// probeAlertHealth returns nil when healthURL answers 200.
func probeAlertHealth(ctx context.Context, client *http.Client, healthURL string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, healthURL, nil)
	if err != nil {
		return errors.NewConfigurationError("invalid alert health URL", urlutil.ParseErrorReason(err))
	}

	resp, err := client.Do(req)
	if err != nil {
		// Transport and redirect errors can echo credentials outside URL tokens, so only a
		// fixed category is reported.
		return errors.NewServiceUnavailableError("alert system health request failed: %s", transportFailure(err))
	}

	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return errors.NewServiceUnavailableError("alert system health returned %d", resp.StatusCode)
	}

	return nil
}

// transportFailure names the kind of a failed health request without any of its text.
func transportFailure(err error) string {
	var (
		dnsErr  *net.DNSError
		netErr  net.Error
		certErr *tls.CertificateVerificationError
		hostErr x509.HostnameError
		authErr x509.UnknownAuthorityError
		recErr  tls.RecordHeaderError
	)

	switch {
	case errors.As(err, &dnsErr):
		return "host name lookup failed"
	case errors.Is(err, syscall.ECONNREFUSED):
		return "connection refused"
	case errors.As(err, &certErr), errors.As(err, &hostErr), errors.As(err, &authErr), errors.As(err, &recErr):
		return "TLS handshake failed"
	case errors.As(err, &netErr) && netErr.Timeout():
		return "timed out"
	default:
		return "request failed"
	}
}
