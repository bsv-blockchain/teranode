package utxoset

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// TestStoreRefusesToStartWithThePrunerSkippingCatchup: on this store the pruner also runs the
// deep stamp, so pruner_skipDuringCatchup would switch off both the stamp and every partition
// drop for the whole of catch-up and fill the disk in silence. The store refuses to open rather
// than run that way, before any write, and the message names the lever an operator who wants
// an archive should use instead.
func TestStoreRefusesToStartWithThePrunerSkippingCatchup(t *testing.T) {
	parallelOnOwnDatabase(t)

	ctx := context.Background()

	u, err := url.Parse(testDSN(t))
	require.NoError(t, err)

	tSettings := settings.NewSettings()
	tSettings.Pruner.SkipDuringCatchup = true

	s, err := New(ctx, ulogger.TestLogger{}, tSettings, u)
	require.Nil(t, s)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.ErrConfiguration), "a configuration refusal, not a storage fault: %v", err)
	require.Contains(t, err.Error(), "pruner_skipDuringCatchup")
	require.Contains(t, err.Error(), "has no off switch")
	require.Contains(t, err.Error(), "utxostore_retainWindowsIndefinitely")

	// The same settings with the flag off open normally, so the refusal is the flag's alone.
	tSettings.Pruner.SkipDuringCatchup = false

	s, err = New(ctx, ulogger.TestLogger{}, tSettings, u)
	require.NoError(t, err)
	require.NoError(t, s.Close(ctx))
}

// Below the reorg depth the node accepts, the store refuses to start, names the setting that lets it,
// and writes nothing, so the refusal leaves no width record to fix the database's widths. With the
// setting it starts on widths scaled to the retention.
func TestStoreRefusesARetentionBelowTheReorgDepth(t *testing.T) {
	parallelOnOwnDatabase(t)

	ctx := context.Background()

	u, err := url.Parse(testDSN(t))
	require.NoError(t, err)

	tSettings := settings.NewSettings()
	tSettings.GlobalBlockHeightRetention = 8

	s, err := New(ctx, ulogger.TestLogger{}, tSettings, u)
	require.Nil(t, s)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.ErrConfiguration), "a configuration refusal, not a storage fault: %v", err)
	require.Contains(t, err.Error(), "utxostore_allowRetentionBelowReorgDepth")

	pool, err := pgxpool.New(ctx, u.String())
	require.NoError(t, err)

	var written bool

	require.NoError(t, pool.QueryRow(ctx, `SELECT to_regclass('utxoset_widths') IS NOT NULL OR to_regclass('tx_mined_floor') IS NOT NULL`).Scan(&written))
	pool.Close()
	require.False(t, written, "the refusal wrote nothing")

	tSettings.UtxoStore.AllowRetentionBelowReorgDepth = true
	tSettings.UtxoStore.BlockHeightRetentionAdjustment = 50

	logs := &warnRecorder{}

	s, err = New(ctx, logs, tSettings, u)
	require.NoError(t, err)
	require.Equal(t, WidthsFor(8), s.widths, "the first start records the widths of its retention")
	require.True(t, logs.has("utxostore_blockHeightRetentionAdjustment=50 is not applied"), "%q", logs.warns)
	require.NoError(t, s.Close(ctx))
}

// warnRecorder keeps the warnings a store logs.
type warnRecorder struct {
	ulogger.TestLogger

	mu    sync.Mutex
	warns []string
}

func (w *warnRecorder) Warnf(format string, args ...interface{}) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.warns = append(w.warns, fmt.Sprintf(format, args...))
}

func (w *warnRecorder) has(s string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()

	for _, m := range w.warns {
		if strings.Contains(m, s) {
			return true
		}
	}

	return false
}
