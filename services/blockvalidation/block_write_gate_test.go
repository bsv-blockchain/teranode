package blockvalidation

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/stretchr/testify/require"
)

// gateHangGuard bounds every wait on a goroutine so a gate that never releases fails by name
// instead of hanging the package. It orders nothing: each wait is on a channel.
const gateHangGuard = 10 * time.Second

// gateNoEventWindow is how long a test watches for something that must not happen.
const gateNoEventWindow = 50 * time.Millisecond

func gateTestHash(label string) chainhash.Hash {
	return chainhash.HashH([]byte(label))
}

// gateEntryCount reads the number of live entries under the gate's own lock.
func gateEntryCount(gate *blockWriteGate) int {
	gate.mu.Lock()
	defer gate.mu.Unlock()

	return len(gate.entries)
}

func gateAwait(t *testing.T, signal <-chan struct{}, what string) {
	t.Helper()

	select {
	case <-signal:
	case <-time.After(gateHangGuard):
		require.FailNow(t, "timed out waiting for "+what)
	}
}

// gateAcquireAsync acquires in a goroutine and reports the release function and error.
type gateAcquireResult struct {
	release func()
	err     error
}

func gateAcquireAsync(gate *blockWriteGate, ctx context.Context, hash chainhash.Hash) <-chan gateAcquireResult {
	result := make(chan gateAcquireResult, 1)

	go func() {
		release, err := gate.acquire(ctx, hash)
		result <- gateAcquireResult{release: release, err: err}
	}()

	return result
}

// TestBlockWriteGate pins the gate's contract: one holder per block hash, a waiter that can be
// cancelled, no entry left behind, and a wait hook that fires on contention only.
func TestBlockWriteGate(t *testing.T) {
	hashA := gateTestHash("block-a")
	hashB := gateTestHash("block-b")

	tests := []struct {
		name string
		run  func(t *testing.T, gate *blockWriteGate)
	}{
		{
			name: "second acquire on the same hash waits until release",
			run: func(t *testing.T, gate *blockWriteGate) {
				waiting := make(chan struct{}, 1)
				gate.onWait = func(chainhash.Hash) { waiting <- struct{}{} }

				first, err := gate.acquire(context.Background(), hashA)
				require.NoError(t, err)

				second := gateAcquireAsync(gate, context.Background(), hashA)
				gateAwait(t, waiting, "the second caller to find the gate held")

				select {
				case <-second:
					require.FailNow(t, "the second caller took the gate while the first held it")
				case <-time.After(gateNoEventWindow):
				}

				first()

				var got gateAcquireResult
				select {
				case got = <-second:
				case <-time.After(gateHangGuard):
					require.FailNow(t, "the second caller never took the gate after the release")
				}

				require.NoError(t, got.err)
				got.release()
			},
		},
		{
			name: "different hashes do not wait",
			run: func(t *testing.T, gate *blockWriteGate) {
				var waits atomic.Int32
				gate.onWait = func(chainhash.Hash) { waits.Add(1) }

				first, err := gate.acquire(context.Background(), hashA)
				require.NoError(t, err)

				other := gateAcquireAsync(gate, context.Background(), hashB)

				var got gateAcquireResult
				select {
				case got = <-other:
				case <-time.After(gateHangGuard):
					require.FailNow(t, "a different hash waited behind a held gate")
				}

				require.NoError(t, got.err)
				require.Equal(t, 2, gateEntryCount(gate))
				require.Zero(t, waits.Load(), "no wait on a different hash")

				got.release()
				first()
			},
		},
		{
			name: "context cancel while waiting returns the context error and leaves the holder in place",
			run: func(t *testing.T, gate *blockWriteGate) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				// The hook runs in the waiter before it blocks, so the cancel is already
				// pending when the waiter starts to wait.
				gate.onWait = func(chainhash.Hash) { cancel() }

				first, err := gate.acquire(context.Background(), hashA)
				require.NoError(t, err)

				second := gateAcquireAsync(gate, ctx, hashA)

				var got gateAcquireResult
				select {
				case got = <-second:
				case <-time.After(gateHangGuard):
					require.FailNow(t, "a cancelled waiter never returned")
				}

				require.ErrorIs(t, got.err, context.Canceled)
				require.Nil(t, got.release)

				gate.mu.Lock()
				entry := gate.entries[hashA]
				require.NotNil(t, entry, "the holder's entry stays")
				require.Equal(t, 1, entry.refs, "only the holder is counted")
				gate.mu.Unlock()

				first()
				require.Zero(t, gateEntryCount(gate))
			},
		},
		{
			name: "entries map is empty after all releases",
			run: func(t *testing.T, gate *blockWriteGate) {
				const callers = 16

				var (
					wg      sync.WaitGroup
					inside  atomic.Int32
					overlap atomic.Int32
				)

				for range callers {
					wg.Add(1)

					go func() {
						defer wg.Done()

						release, err := gate.acquire(context.Background(), hashA)
						if err != nil {
							return
						}

						if inside.Add(1) != 1 {
							overlap.Add(1)
						}

						inside.Add(-1)
						release()
					}()
				}

				done := make(chan struct{})
				go func() {
					wg.Wait()
					close(done)
				}()
				gateAwait(t, done, "every caller to pass the gate")

				require.Zero(t, overlap.Load(), "two callers held the gate at once")
				require.Zero(t, gateEntryCount(gate))
			},
		},
		{
			name: "tryAcquire takes a free gate and refuses a held one without waiting",
			run: func(t *testing.T, gate *blockWriteGate) {
				var waits atomic.Int32
				gate.onWait = func(chainhash.Hash) { waits.Add(1) }

				first, ok := gate.tryAcquire(hashA)
				require.True(t, ok)
				require.NotNil(t, first)

				second, ok := gate.tryAcquire(hashA)
				require.False(t, ok, "a held gate was taken twice")
				require.Nil(t, second)
				require.Zero(t, waits.Load(), "tryAcquire never waits")

				gate.mu.Lock()
				require.Equal(t, 1, gate.entries[hashA].refs, "a refused caller keeps no reference")
				gate.mu.Unlock()

				first()
				require.Zero(t, gateEntryCount(gate))

				again, ok := gate.tryAcquire(hashA)
				require.True(t, ok, "the gate is free after the release")
				again()
				require.Zero(t, gateEntryCount(gate))
			},
		},
		{
			name: "waitFree returns once the holder releases, leaves the gate free, and stops on cancel",
			run: func(t *testing.T, gate *blockWriteGate) {
				waiting := make(chan struct{}, 2)
				gate.onWait = func(chainhash.Hash) { waiting <- struct{}{} }

				holder, err := gate.acquire(context.Background(), hashA)
				require.NoError(t, err)

				freed := make(chan error, 1)
				go func() { freed <- gate.waitFree(context.Background(), hashA) }()

				gateAwait(t, waiting, "waitFree to find the gate held")

				select {
				case err = <-freed:
					require.FailNow(t, "waitFree returned while the gate was held", "error: %v", err)
				case <-time.After(gateNoEventWindow):
				}

				holder()

				select {
				case err = <-freed:
				case <-time.After(gateHangGuard):
					require.FailNow(t, "waitFree never returned after the release")
				}

				require.NoError(t, err)
				require.Zero(t, gateEntryCount(gate), "waitFree leaves the gate free")

				holder, err = gate.acquire(context.Background(), hashA)
				require.NoError(t, err)

				ctx, cancel := context.WithCancel(context.Background())
				gate.onWait = func(chainhash.Hash) { cancel() }

				require.ErrorIs(t, gate.waitFree(ctx, hashA), context.Canceled)

				holder()
				require.Zero(t, gateEntryCount(gate))
			},
		},
		{
			name: "onWait fires only on contention",
			run: func(t *testing.T, gate *blockWriteGate) {
				var waits atomic.Int32

				waiting := make(chan struct{}, 1)
				gate.onWait = func(chainhash.Hash) {
					waits.Add(1)
					waiting <- struct{}{}
				}

				// Uncontended, one after another: no wait.
				for range 3 {
					release, err := gate.acquire(context.Background(), hashA)
					require.NoError(t, err)
					release()
				}

				require.Zero(t, waits.Load(), "no wait without contention")

				first, err := gate.acquire(context.Background(), hashA)
				require.NoError(t, err)

				second := gateAcquireAsync(gate, context.Background(), hashA)
				gateAwait(t, waiting, "the contended caller")
				first()

				var got gateAcquireResult
				select {
				case got = <-second:
				case <-time.After(gateHangGuard):
					require.FailNow(t, "the contended caller never took the gate")
				}

				got.release()
				require.Equal(t, int32(1), waits.Load(), "one wait for one contended acquire")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.run(t, &blockWriteGate{})
		})
	}
}

// BenchmarkBlockWriteGate measures one uncontended acquire and release.
func BenchmarkBlockWriteGate(b *testing.B) {
	gate := &blockWriteGate{}
	hash := gateTestHash("bench")
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		release, err := gate.acquire(ctx, hash)
		if err != nil {
			b.Fatal(err)
		}

		release()
	}
}
