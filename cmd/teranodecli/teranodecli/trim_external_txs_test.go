package teranodecli

import (
	"bytes"
	"context"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/stretchr/testify/require"
)

// fakeTrimmer answers TrimExternalTx from a table keyed by txid and records what it was asked.
type fakeTrimmer struct {
	mu       sync.Mutex
	outcomes map[chainhash.Hash]aerospike.TrimExternalOutcome
	failing  map[chainhash.Hash]bool
	asked    []chainhash.Hash
	dryRuns  []bool
}

func (f *fakeTrimmer) TrimExternalTx(_ context.Context, txHash *chainhash.Hash, dryRun bool) (aerospike.TrimExternalOutcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.asked = append(f.asked, *txHash)
	f.dryRuns = append(f.dryRuns, dryRun)

	if f.failing[*txHash] {
		return "", errors.NewStorageError("output does not match")
	}

	return f.outcomes[*txHash], nil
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
	require.Equal(t, []externalTxFile{{hash: large, size: 100}, {hash: small, size: 10}}, files, "only .tx files, largest first")
}

// TestTrimExternalTxs pins the run over many files: the dry-run flag reaches the store, a
// failure is reported and does not stop the others, and the limit cuts the list.
func TestTrimExternalTxs(t *testing.T) {
	a, b, c := chainhash.HashH([]byte("a")), chainhash.HashH([]byte("b")), chainhash.HashH([]byte("c"))
	files := []externalTxFile{{hash: a, size: 300}, {hash: b, size: 200}, {hash: c, size: 100}}

	cases := []struct {
		name     string
		dryRun   bool
		limit    int
		failing  map[chainhash.Hash]bool
		wantErr  bool
		wantSeen int
		wantOut  []string
	}{
		{"converts every file", false, 0, nil, false, 3, []string{"trimmed: 2", "not-mined: 1", ".tx bytes converted: 500, errors: 0"}},
		{"dry run", true, 0, nil, false, 3, []string{".tx bytes converted: 500"}},
		{"a failure is reported and the rest still run", false, 0, map[chainhash.Hash]bool{b: true}, true, 3, []string{"error " + b.String(), "trimmed: 1", "errors: 1"}},
		{"limit", false, 1, nil, false, 1, []string{"trimmed: 1"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			outcome := aerospike.TrimExternalTrimmed
			if tc.dryRun {
				outcome = aerospike.TrimExternalWouldTrim
			}

			trimmer := &fakeTrimmer{
				outcomes: map[chainhash.Hash]aerospike.TrimExternalOutcome{a: outcome, b: outcome, c: aerospike.TrimExternalNotMined},
				failing:  tc.failing,
			}

			var out bytes.Buffer

			err := trimExternalTxs(context.Background(), trimmer, files, tc.dryRun, tc.limit, 2, &out)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			require.Len(t, trimmer.asked, tc.wantSeen)

			for _, dryRun := range trimmer.dryRuns {
				require.Equal(t, tc.dryRun, dryRun)
			}

			for _, want := range tc.wantOut {
				require.Contains(t, out.String(), want)
			}
		})
	}
}
