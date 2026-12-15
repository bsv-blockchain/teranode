package p2p

import (
	"context"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/require"
)

// fakeAlertClient answers LatestAlertSequence with latest, and records whether Close ran.
type fakeAlertClient struct {
	latest func(ctx context.Context) (uint32, bool, error)
	closed bool
}

func (f *fakeAlertClient) LatestAlertSequence(ctx context.Context) (uint32, bool, error) {
	return f.latest(ctx)
}

func (f *fakeAlertClient) Close() error {
	f.closed = true
	return nil
}

// TestRefreshAlertSequence pins that node_status carries the alert sequence only
// while the alert service answers, and that a hung alert service cannot stall the lookup.
func TestRefreshAlertSequence(t *testing.T) {
	previous := uint32(9)

	tests := []struct {
		name          string
		latest        func(ctx context.Context) (uint32, bool, error)
		wantAvailable bool
		wantSequence  *uint32
	}{
		{
			name:          "alert service answers",
			latest:        func(context.Context) (uint32, bool, error) { return 12, true, nil },
			wantAvailable: true,
			wantSequence:  func() *uint32 { v := uint32(12); return &v }(),
		},
		{
			name:          "genesis alert is sequence 0",
			latest:        func(context.Context) (uint32, bool, error) { return 0, true, nil },
			wantAvailable: true,
			wantSequence:  func() *uint32 { v := uint32(0); return &v }(),
		},
		{
			name:          "no alert stored yet",
			latest:        func(context.Context) (uint32, bool, error) { return 0, false, nil },
			wantAvailable: true,
		},
		{
			name: "alert service unreachable",
			latest: func(context.Context) (uint32, bool, error) {
				return 0, false, errors.NewServiceUnavailableError("connection refused")
			},
		},
		{
			name: "alert service hangs",
			latest: func(ctx context.Context) (uint32, bool, error) {
				<-ctx.Done()
				return 0, false, ctx.Err()
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			restore := alertStatusTimeout
			alertStatusTimeout = 50 * time.Millisecond
			t.Cleanup(func() { alertStatusTimeout = restore })

			s := &Server{logger: &ulogger.TestLogger{}}
			s.SetAlertClient(&fakeAlertClient{latest: tt.latest})
			s.alertSequence.Store(&previous)

			start := time.Now()
			available := s.refreshAlertSequence(context.Background(), true)

			require.Less(t, time.Since(start), time.Second, "the lookup must be bounded by alertStatusTimeout")
			require.Equal(t, tt.wantAvailable, available)
			require.Equal(t, tt.wantSequence, s.alertSequence.Load())
		})
	}
}

// TestPollAlertSequence_StopsOnCancel pins that the poller fills the cache on its
// first pass and exits when the service context ends.
func TestPollAlertSequence_StopsOnCancel(t *testing.T) {
	s := &Server{logger: &ulogger.TestLogger{}}
	s.SetAlertClient(&fakeAlertClient{latest: func(context.Context) (uint32, bool, error) { return 5, true, nil }})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		s.pollAlertSequence(ctx)
		close(done)
	}()

	require.Eventually(t, func() bool { return s.alertSequence.Load() != nil }, time.Second, 5*time.Millisecond)
	require.Equal(t, uint32(5), *s.alertSequence.Load())

	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("pollAlertSequence did not exit after its context was cancelled")
	}
}

// TestCloseAlertClient pins that Stop releases a client it was given and is a no-op without one.
func TestCloseAlertClient(t *testing.T) {
	require.NoError(t, (&Server{}).closeAlertClient())

	client := &fakeAlertClient{}
	s := &Server{}
	s.SetAlertClient(client)

	require.NoError(t, s.closeAlertClient())
	require.True(t, client.closed)
}
