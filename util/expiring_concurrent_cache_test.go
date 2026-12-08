//go:build test_all || test_util

package util

import (
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

// go test -v -tags test_util ./test/...

func TestExpiringConcurrentCacheGetOrSet(t *testing.T) {
	t.Run("get reads without filling", func(t *testing.T) {
		cache := NewExpiringConcurrentCache[int, int](time.Minute)
		t.Cleanup(cache.Stop)

		_, found := cache.Get(1)
		require.False(t, found)

		_, err := cache.GetOrSet(1, func() (int, bool, error) { return 7, true, nil })
		require.NoError(t, err)

		value, found := cache.Get(1)
		require.True(t, found)
		require.Equal(t, 7, value)
	})

	// A waiter releases what it holds before it waits, and the leader, which never waits, does not.
	t.Run("before wait runs for a waiter, before it waits", func(t *testing.T) {
		cache := NewExpiringConcurrentCache[int, int](time.Minute)
		t.Cleanup(cache.Stop)

		started, release, released := make(chan struct{}), make(chan struct{}), make(chan struct{})
		leaderWaited := false
		g := errgroup.Group{}

		g.Go(func() error {
			_, err := cache.GetOrSetBeforeWait(1, func() (int, bool, error) {
				close(started)
				<-release

				return 7, true, nil
			}, func() { leaderWaited = true })

			return err
		})

		<-started

		g.Go(func() error {
			value, err := cache.GetOrSetBeforeWait(1, func() (int, bool, error) { return 0, false, errors.NewProcessingError("a waiter fetched") },
				func() { close(released) })
			if value != 7 {
				return errors.NewProcessingError("waiter got %d", value)
			}

			return err
		})

		select {
		case <-released:
		case <-time.After(5 * time.Second):
			t.Fatal("the waiter did not call before wait while the fetch was in flight")
		}

		close(release)
		require.NoError(t, g.Wait())
		require.False(t, leaderWaited)
	})

	t.Run("value is already in the cache", func(t *testing.T) {
		cache := NewExpiringConcurrentCache[chainhash.Hash, int](120 * time.Second)
		key, err := chainhash.NewHashFromStr("1")
		require.NoError(t, err)

		key2, err := chainhash.NewHashFromStr("2")
		require.NoError(t, err)

		var counter int

		g := errgroup.Group{}

		// Test the case where the value is already in the cache
		for i := 0; i < 100_000; i++ {
			g.Go(func() error {
				val, err := cache.GetOrSet(*key, func() (int, bool, error) {
					counter++
					return 1, true, nil
				})
				require.NoError(t, err)
				require.Equal(t, 1, val)

				return nil
			})
			g.Go(func() error {
				val, err := cache.GetOrSet(*key2, func() (int, bool, error) {
					counter++
					return 2, true, nil
				})
				require.NoError(t, err)
				require.Equal(t, 2, val)

				return nil
			})
		}

		err = g.Wait()
		require.NoError(t, err)

		assert.Equal(t, 2, counter)
	})

	t.Run("missing value", func(t *testing.T) {
		cache := NewExpiringConcurrentCache[chainhash.Hash, int](120 * time.Second)
		key, err := chainhash.NewHashFromStr("1")
		require.NoError(t, err)

		var counter int

		g := errgroup.Group{}

		// Test the case where the value is already in the cache
		for i := 0; i < 100_000; i++ {
			g.Go(func() error {
				val, err := cache.GetOrSet(*key, func() (int, bool, error) {
					counter++
					return 1, false, errors.NewStorageError("error file does not exist")
				})
				require.Error(t, err)
				require.Equal(t, cache.ZeroValue, val)

				return nil
			})
		}

		err = g.Wait()
		require.NoError(t, err)

		assert.Greater(t, counter, 1, "should have tried more than once to read the value")
	})

	t.Run("disallow caching", func(t *testing.T) {
		cache := NewExpiringConcurrentCache[chainhash.Hash, int](120 * time.Second)
		key, err := chainhash.NewHashFromStr("1")
		require.NoError(t, err)

		var counter int

		g := errgroup.Group{}

		// Test the case where the value is already in the cache
		for i := 0; i < 100_000; i++ {
			g.Go(func() error {
				val, err := cache.GetOrSet(*key, func() (int, bool, error) {
					counter++
					return 1, false, nil
				})
				require.NoError(t, err)
				require.Equal(t, 1, val)

				return nil
			})
		}

		err = g.Wait()
		require.NoError(t, err)

		// check that the item was retrieved more than once, since caching is disabled
		assert.Greater(t, counter, 1)
	})

}
