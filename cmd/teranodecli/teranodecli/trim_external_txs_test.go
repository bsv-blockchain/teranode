package teranodecli

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/cmd/seeder"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// fakeTrimmer answers TrimExternalTx from a table keyed by txid and records each call and each
// filesystem sync, in order. A file whose table outcome is trimmed answers written on the write pass.
type fakeTrimmer struct {
	mu       sync.Mutex
	outcomes map[chainhash.Hash]aerospike.TrimExternalOutcome
	failing  map[chainhash.Hash]bool
	events   []string
}

func (f *fakeTrimmer) TrimExternalTx(_ context.Context, txHash *chainhash.Hash, mode aerospike.TrimExternalMode) (aerospike.TrimExternalOutcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.events = append(f.events, fmt.Sprintf("%d %s", mode, txHash))

	if f.failing[*txHash] {
		return "", errors.NewStorageError("output does not match")
	}

	outcome := f.outcomes[*txHash]

	switch {
	case outcome != aerospike.TrimExternalTrimmed:
		return outcome, nil
	case mode == aerospike.TrimExternalCheck:
		return aerospike.TrimExternalWouldTrim, nil
	case mode == aerospike.TrimExternalWrite:
		return aerospike.TrimExternalWritten, nil
	default:
		return aerospike.TrimExternalTrimmed, nil
	}
}

func (f *fakeTrimmer) sync(err error) func(string) error {
	return func(dir string) error {
		f.mu.Lock()
		defer f.mu.Unlock()

		f.events = append(f.events, "sync "+dir)

		return err
	}
}

// index is the position of an event, or -1.
func (f *fakeTrimmer) index(event string) int {
	return slices.Index(f.events, event)
}

func TestExternalStoreDir(t *testing.T) {
	cases := []struct {
		name, storeURL, want string
		wantErr              bool
	}{
		{"absolute file path", "aerospike://localhost:3000/utxo-store?set=utxo&externalStore=file:///root/data/external", "/root/data/external", false},
		{"relative file path", "aerospike://localhost:3000/utxo-store?set=utxo&externalStore=file://./data/external", "./data/external", false},
		{"no external store", "aerospike://localhost:3000/utxo-store?set=utxo", "", true},
		{"not a file store", "aerospike://localhost:3000/utxo-store?set=utxo&externalStore=s3://bucket/external", "", true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			u, err := url.Parse(tc.storeURL)
			require.NoError(t, err)

			dir, err := externalStoreDir(u)
			if tc.wantErr {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.want, dir)
		})
	}
}

func TestListExternalTxFiles(t *testing.T) {
	dir := t.TempDir()
	small, large := chainhash.HashH([]byte("small")), chainhash.HashH([]byte("large"))

	write := func(name string, size int) {
		sub := filepath.Join(dir, name[:2])
		require.NoError(t, os.MkdirAll(sub, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(sub, name), make([]byte, size), 0o600))
	}

	write(small.String()+".tx", 10)
	write(large.String()+".tx", 100)
	write(large.String()+".tx.sha256", 5)
	write(small.String()+".outputs", 5)

	files, err := listExternalTxFiles(dir)
	require.NoError(t, err)
	require.Equal(t, []externalTxFile{
		{hash: large, size: 100, dir: filepath.Join(dir, large.String()[:2])},
		{hash: small, size: 10, dir: filepath.Join(dir, small.String()[:2])},
	}, files, "only .tx files, largest first")
}

// TestTrimExternalTxs pins the run over many files: no .tx is deleted before a filesystem sync that
// follows its .outputs write, a failure is reported and does not stop the others, a failed sync
// deletes nothing, and the limit cuts the list.
func TestTrimExternalTxs(t *testing.T) {
	a, b, c := chainhash.HashH([]byte("a")), chainhash.HashH([]byte("b")), chainhash.HashH([]byte("c"))
	files := []externalTxFile{{hash: a, size: 300, dir: "d1"}, {hash: b, size: 200, dir: "d2"}, {hash: c, size: 100, dir: "d1"}}
	dirOf := map[chainhash.Hash]string{a: "d1", b: "d2", c: "d1"}

	write, finish, check := int(aerospike.TrimExternalWrite), int(aerospike.TrimExternalFinish), int(aerospike.TrimExternalCheck)

	cases := []struct {
		name         string
		dryRun       bool
		limit        int
		failing      map[chainhash.Hash]bool
		syncErr      error
		wantErr      bool
		wantFinished []chainhash.Hash
		wantOut      []string
	}{
		{"converts every file", false, 0, nil, nil, false, []chainhash.Hash{a, b}, []string{"trimmed: 2", "not-mined: 1", ".tx bytes converted: 500, errors: 0"}},
		{"dry run", true, 0, nil, nil, false, nil, []string{"would-trim: 2", ".tx bytes converted: 500"}},
		{"a failure is reported and the rest still run", false, 0, map[chainhash.Hash]bool{b: true}, nil, true, []chainhash.Hash{a}, []string{"error " + b.String(), "trimmed: 1", "errors: 1"}},
		{"a failed sync deletes nothing", false, 0, nil, errors.NewStorageError("disk"), true, nil, []string{"not-mined: 1"}},
		{"limit", false, 1, nil, nil, false, []chainhash.Hash{a}, []string{"trimmed: 1"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			trimmer := &fakeTrimmer{
				outcomes: map[chainhash.Hash]aerospike.TrimExternalOutcome{a: aerospike.TrimExternalTrimmed, b: aerospike.TrimExternalTrimmed, c: aerospike.TrimExternalNotMined},
				failing:  tc.failing,
			}

			var out bytes.Buffer

			err := trimExternalTxs(context.Background(), trimmer, files, tc.dryRun, tc.limit, 2, trimmer.sync(tc.syncErr), &out)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			seen := files
			if tc.limit > 0 {
				seen = files[:tc.limit]
			}

			for _, file := range seen {
				first := write
				if tc.dryRun {
					first = check
				}

				require.GreaterOrEqual(t, trimmer.index(fmt.Sprintf("%d %s", first, file.hash)), 0, "every file gets its first pass")
			}

			for _, hash := range []chainhash.Hash{a, b, c} {
				finishedAt := trimmer.index(fmt.Sprintf("%d %s", finish, hash))

				if !slices.Contains(tc.wantFinished, hash) {
					require.Equal(t, -1, finishedAt, "%s must keep its .tx", hash)
					continue
				}

				syncAt := trimmer.index("sync " + dirOf[hash])
				require.Greater(t, syncAt, trimmer.index(fmt.Sprintf("%d %s", write, hash)), "its directory's sync follows the write")
				require.Greater(t, finishedAt, syncAt, "the .tx is deleted only after its directory's sync")
			}

			for _, want := range tc.wantOut {
				require.Contains(t, out.String(), want)
			}
		})
	}
}

// TestTrimExternalTxsExecute pins that the command lists and syncs the directory the store's URL
// names, and deletes a .tx only after that sync.
func TestTrimExternalTxsExecute(t *testing.T) {
	dir := t.TempDir()
	hash := chainhash.HashH([]byte("execute"))
	sub := filepath.Join(dir, hash.String()[:2])
	require.NoError(t, os.MkdirAll(sub, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(sub, hash.String()+".tx"), make([]byte, 10), 0o600))

	storeURL, err := url.Parse("aerospike://localhost:3000/utxo-store?set=utxo&externalStore=file://" + dir)
	require.NoError(t, err)

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.UtxoStore = storeURL

	trimmer := &fakeTrimmer{outcomes: map[chainhash.Hash]aerospike.TrimExternalOutcome{hash: aerospike.TrimExternalTrimmed}}

	var synced []string

	openBefore, syncBefore := openExternalTxTrimmer, syncExternalStoreDir
	require.Equal(t, reflect.ValueOf(seeder.SyncFilesystem).Pointer(), reflect.ValueOf(syncBefore).Pointer(), "the command syncs with the seeder's filesystem sync")

	t.Cleanup(func() { openExternalTxTrimmer, syncExternalStoreDir = openBefore, syncBefore })

	openExternalTxTrimmer = func(context.Context, ulogger.Logger, *settings.Settings, *url.URL) (externalTxTrimmer, error) {
		return trimmer, nil
	}
	syncExternalStoreDir = func(path string) error {
		synced = append(synced, path)
		return trimmer.sync(nil)(path)
	}

	fs := flag.NewFlagSet("trim-external-txs", flag.ContinueOnError)

	var out bytes.Buffer

	require.NoError(t, trimExternalTxsExecute(ulogger.TestLogger{}, tSettings, registerTrimExternalTxsFlags(fs), &out)(nil))
	require.Equal(t, []string{sub}, synced, "the directory the file was written in is synced")
	require.Greater(t, trimmer.index(fmt.Sprintf("%d %s", aerospike.TrimExternalFinish, hash)), trimmer.index("sync "+sub))
	require.Contains(t, out.String(), "trimmed: 1")
}
