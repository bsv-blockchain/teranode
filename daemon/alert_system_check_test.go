package daemon

import (
	"bytes"
	"context"
	"crypto/x509"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/require"
)

// alertCheckSettings returns settings that require the alert system, with the given health
// address and a short startup timeout, and shortens the poll interval for the test.
func alertCheckSettings(t *testing.T, healthAddress string) *settings.Settings {
	t.Helper()

	previous := alertSystemPollInterval
	alertSystemPollInterval = 10 * time.Millisecond

	t.Cleanup(func() { alertSystemPollInterval = previous })

	tSettings := settings.NewSettings()
	tSettings.BlockChain.RequireAlertSystem = true
	tSettings.Alert.HealthAddress = healthAddress
	tSettings.Alert.StartupTimeout = 2 * time.Second

	return tSettings
}

func TestCheckAlertSystemRedactsCredentials(t *testing.T) {
	t.Setenv("PRETTY_LOGS", "false")
	const password = "health-password-secret"
	for _, scenario := range []string{"live", "timeout", "cancelled", "unreachable", "malformed", "invalid scheme"} {
		t.Run(scenario, func(t *testing.T) {
			var authenticated atomic.Bool
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				user, pass, ok := r.BasicAuth()
				authenticated.Store(ok && user == "health-user" && pass == password)
				if scenario != "live" {
					w.WriteHeader(http.StatusServiceUnavailable)
				}
			}))
			t.Cleanup(srv.Close)
			address := strings.Replace(srv.URL, "http://", "http://health-user:"+password+"@", 1)
			ctx := t.Context()
			switch scenario {
			case "unreachable":
				srv.Close()
			case "malformed":
				address = "http://health-user:" + password + "%zz@localhost"
			case "invalid scheme":
				address = "ftp://health-user:" + password + "@localhost"
			case "cancelled":
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}

			tSettings := alertCheckSettings(t, address)
			tSettings.Alert.StartupTimeout = 30 * time.Millisecond
			var logs bytes.Buffer
			logger := ulogger.New("alert-check-test", ulogger.WithWriter(&logs), ulogger.WithLevel("INFO"))
			err := checkAlertSystem(ctx, logger, tSettings, false)
			if scenario == "live" {
				require.NoError(t, err)
				require.True(t, authenticated.Load(), "the request must retain its credentials")
				require.Contains(t, logs.String(), "alert system is up")
			} else {
				require.Error(t, err)
				require.NotContains(t, err.Error(), password)
			}
			require.NotContains(t, logs.String(), password)
		})
	}
}

func TestProbeAlertHealthRedactsCredentials(t *testing.T) {
	const password = "redirect-password-secret"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		// The unescaped question mark makes net/url echo the password as an
		// invalid port in the nested redirect error, outside the URL itself.
		w.Header().Set("Location", "http://health-user:"+password+"?@localhost")
		w.WriteHeader(http.StatusFound)
	}))
	t.Cleanup(srv.Close)

	for _, address := range []string{srv.URL, "http://health-user:" + password + "%zz@localhost"} {
		err := probeAlertHealth(t.Context(), srv.Client(), address)
		require.Error(t, err)
		require.NotContains(t, err.Error(), password)
	}
}

// alertHealthServer answers alertHealthPath with 503 for the first failures requests, then 200.
func alertHealthServer(t *testing.T, failures int32) (*httptest.Server, *atomic.Int32) {
	t.Helper()

	var calls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != alertHealthPath {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		if calls.Add(1) <= failures {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}

		w.WriteHeader(http.StatusOK)
	}))

	t.Cleanup(srv.Close)

	return srv, &calls
}

func TestCheckAlertSystem(t *testing.T) {
	logger := ulogger.TestLogger{}

	t.Run("not required", func(t *testing.T) {
		tSettings := alertCheckSettings(t, "")
		tSettings.BlockChain.RequireAlertSystem = false

		require.NoError(t, checkAlertSystem(t.Context(), logger, tSettings, false))
	})

	t.Run("alert service in this process", func(t *testing.T) {
		tSettings := alertCheckSettings(t, "")
		tSettings.BlockChain.RequireAlertSystem = false

		var logs bytes.Buffer
		require.NoError(t, checkAlertSystem(t.Context(), ulogger.New("alert-check-test", ulogger.WithWriter(&logs)), tSettings, true))
		require.NotContains(t, logs.String(), "blockchain_requireAlertSystem is false", "an all-in-one node must not warn about a check it does not need")
	})

	t.Run("no health address", func(t *testing.T) {
		tSettings := alertCheckSettings(t, "")

		err := checkAlertSystem(t.Context(), logger, tSettings, false)
		require.ErrorIs(t, err, errors.ErrConfiguration)
		require.ErrorContains(t, err, "alert_healthAddress is not set")
	})

	for _, address := range []string{
		"alert-system:8000",
		"http://alert-system:8000/health",
		"http://alert-system:8000?x=1",
		"http://alert-system:8000?",
		"http://alert-system:8000#frag",
	} {
		t.Run("invalid health address "+address, func(t *testing.T) {
			tSettings := alertCheckSettings(t, address)

			err := checkAlertSystem(t.Context(), logger, tSettings, false)
			require.ErrorIs(t, err, errors.ErrConfiguration)
		})
	}

	t.Run("non-positive startup timeout", func(t *testing.T) {
		srv, calls := alertHealthServer(t, 0)
		tSettings := alertCheckSettings(t, srv.URL)
		tSettings.Alert.StartupTimeout = 0

		err := checkAlertSystem(t.Context(), logger, tSettings, false)
		require.ErrorIs(t, err, errors.ErrConfiguration)
		require.Zero(t, calls.Load())
	})

	t.Run("alert system live", func(t *testing.T) {
		srv, calls := alertHealthServer(t, 0)
		tSettings := alertCheckSettings(t, srv.URL+"/")

		require.NoError(t, checkAlertSystem(t.Context(), logger, tSettings, false))
		require.Equal(t, int32(1), calls.Load())
	})

	t.Run("alert system becomes live", func(t *testing.T) {
		srv, calls := alertHealthServer(t, 3)
		tSettings := alertCheckSettings(t, srv.URL)

		require.NoError(t, checkAlertSystem(t.Context(), logger, tSettings, false))
		require.Equal(t, int32(4), calls.Load())
	})

	t.Run("alert system never live", func(t *testing.T) {
		srv, calls := alertHealthServer(t, 1<<30)
		tSettings := alertCheckSettings(t, srv.URL)
		tSettings.Alert.StartupTimeout = 100 * time.Millisecond

		err := checkAlertSystem(t.Context(), logger, tSettings, false)
		require.ErrorIs(t, err, errors.ErrServiceUnavailable)
		require.ErrorContains(t, err, "alert_startupTimeout")
		require.Greater(t, calls.Load(), int32(1))
	})

	t.Run("alert system unreachable", func(t *testing.T) {
		srv, _ := alertHealthServer(t, 0)
		address := srv.URL

		srv.Close()

		tSettings := alertCheckSettings(t, address)
		tSettings.Alert.StartupTimeout = 100 * time.Millisecond

		err := checkAlertSystem(t.Context(), logger, tSettings, false)
		require.ErrorIs(t, err, errors.ErrServiceUnavailable)
		require.ErrorContains(t, err, "connection refused")
	})

	t.Run("parent context cancelled", func(t *testing.T) {
		srv, _ := alertHealthServer(t, 1<<30)
		tSettings := alertCheckSettings(t, srv.URL)

		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(50*time.Millisecond, cancel)

		err := checkAlertSystem(ctx, logger, tSettings, false)
		require.ErrorIs(t, err, errors.ErrContextCanceled)
	})
}

func TestTransportFailure(t *testing.T) {
	refused := &url.Error{Op: "Get", URL: "http://u:secret@alert", Err: &net.OpError{Op: "dial", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}}

	for want, err := range map[string]error{
		"host name lookup failed": &url.Error{Op: "Get", URL: "http://u:secret@alert", Err: &net.DNSError{Err: "no such host", Name: "alert"}},
		"connection refused":      refused,
		"TLS handshake failed":    &url.Error{Op: "Get", URL: "https://alert", Err: x509.UnknownAuthorityError{}},
		"timed out":               &url.Error{Op: "Get", URL: "http://alert", Err: context.DeadlineExceeded},
		"request failed":          &url.Error{Op: "Get", URL: "http://alert", Err: io.EOF},
	} {
		require.Equal(t, want, transportFailure(err))
	}
}
