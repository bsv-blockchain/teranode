package teranodecli

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// fakeTrimmer answers TrimExternalTx from a table keyed by txid and records each call with the
// dry-run flag and the highest proven checkpoint. A file whose table outcome is trimmed answers
// would-trim on a dry run.
type fakeTrimmer struct {
	mu       sync.Mutex
	outcomes map[chainhash.Hash]aerospike.TrimExternalOutcome
	failing  map[chainhash.Hash]bool
	calls    []string
}

func (f *fakeTrimmer) TrimExternalTx(_ context.Context, txHash *chainhash.Hash, proven []chaincfg.Checkpoint, dryRun bool) (aerospike.TrimExternalOutcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.calls = append(f.calls, fmt.Sprintf("%t %d %s", dryRun, model.HighestCheckpointHeight(proven), txHash))

	if f.failing[*txHash] {
		return "", errors.NewStorageError("output does not match")
	}

	if outcome := f.outcomes[*txHash]; outcome != aerospike.TrimExternalTrimmed || !dryRun {
		return outcome, nil
	}

	return aerospike.TrimExternalWouldTrim, nil
}

func TestExternalStoreDir(t *testing.T) {
	cases := []struct {
		name, storeURL, want string
		wantErr              bool
	}{
		{"absolute file path", "aerospike://localhost:3000/utxo-store?set=utxo&externalStore=file:///root/data/external", "/root/data/external", false},
		{"file URL with host", "aerospike://localhost:3000/utxo-store?set=utxo&externalStore=file://localhost/root/data/external", "/root/data/external", false},
		{"relative file path", "aerospike://localhost:3000/utxo-store?set=utxo&externalStore=file://./data/external", "data/external", false},
		{"no external store", "aerospike://localhost:3000/utxo-store?set=utxo", "", true},
		{"not a file store", "aerospike://localhost:3000/utxo-store?set=utxo&externalStore=s3://bucket/external", "", true},
		{"malformed, with a password", "aerospike://localhost:3000/utxo-store?set=utxo&externalStore=file://user:secret@host/%25zz", "", true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			u, err := url.Parse(tc.storeURL)
			require.NoError(t, err)

			dir, err := externalStoreDir(u)
			if tc.wantErr {
				require.Error(t, err)
				require.NotContains(t, err.Error(), "secret", "the error never repeats a password")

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
	write("not-a-txid.tx", 50)

	files, err := listExternalTxFiles(dir)
	require.NoError(t, err)
	require.Equal(t, []externalTxFile{{hash: large, size: 100}, {hash: small, size: 10}}, files, "only <txid>.tx files, largest first")

	link := filepath.Join(t.TempDir(), "external")
	require.NoError(t, os.Symlink(dir, link))

	files, err = listExternalTxFiles(link)
	require.NoError(t, err)
	require.Len(t, files, 2, "a symlinked store directory is followed")
}

// TestProvenCheckpoints pins which checkpoints the command trusts: those up to the highest one the
// stored best chain has reached with the pinned hash.
func TestProvenCheckpoints(t *testing.T) {
	h := newMinedSetAuditHarness(t)

	hashes := make([]*chainhash.Hash, 5)
	for height := 1; height <= 4; height++ {
		block, _ := h.storeBlock(false, true)
		hashes[height] = block.Hash()
	}

	at := func(height int32, hash *chainhash.Hash) chaincfg.Checkpoint {
		return chaincfg.Checkpoint{Height: height, Hash: hash}
	}

	other := &chainhash.Hash{0x01}

	cases := []struct {
		name        string
		checkpoints []chaincfg.Checkpoint
		wantHighest uint32
		wantCount   int
	}{
		{"the highest stored match and everything below it", []chaincfg.Checkpoint{at(1, hashes[1]), at(3, hashes[3]), at(4, other), at(6, other)}, 3, 2},
		{"a checkpoint the tip has not reached proves nothing", []chaincfg.Checkpoint{at(6, other)}, 0, 0},
		{"a checkpoint whose stored block has another hash proves nothing", []chaincfg.Checkpoint{at(4, other)}, 0, 0},
		{"the tip itself", []chaincfg.Checkpoint{at(4, hashes[4])}, 4, 1},
		{"no checkpoints", nil, 0, 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			proven, err := provenCheckpoints(h.ctx, h.chain, tc.checkpoints)
			require.NoError(t, err)
			require.Len(t, proven, tc.wantCount)
			require.Equal(t, tc.wantHighest, model.HighestCheckpointHeight(proven))
		})
	}
}

// TestTrimExternalTxs pins the run over many files: each file is passed once with the dry-run flag,
// a failure is reported and does not stop the others, the limit cuts the list, and a worker count
// below one still runs one.
func TestTrimExternalTxs(t *testing.T) {
	a, b, c := chainhash.HashH([]byte("a")), chainhash.HashH([]byte("b")), chainhash.HashH([]byte("c"))
	files := []externalTxFile{{hash: a, size: 300}, {hash: b, size: 200}, {hash: c, size: 100}}

	cases := []struct {
		name    string
		dryRun  bool
		limit   int
		workers int
		failing map[chainhash.Hash]bool
		wantErr bool
		wantOut []string
	}{
		{"converts every file", false, 0, 2, nil, false, []string{"not-mined: 1\ntrimmed: 2\n", ".tx bytes converted: 500, errors: 0"}},
		{"dry run with no workers asked for", true, 0, 0, nil, false, []string{"would-trim: 2", ".tx bytes converted: 500"}},
		{"a failure is reported and the rest still run", false, 0, 2, map[chainhash.Hash]bool{b: true}, true, []string{"error " + b.String(), "trimmed: 1", "errors: 1"}},
		{"limit", false, 1, 2, nil, false, []string{"trimmed: 1"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			trimmer := &fakeTrimmer{
				outcomes: map[chainhash.Hash]aerospike.TrimExternalOutcome{a: aerospike.TrimExternalTrimmed, b: aerospike.TrimExternalTrimmed, c: aerospike.TrimExternalNotMined},
				failing:  tc.failing,
			}

			var out bytes.Buffer

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			err := trimExternalTxs(ctx, trimmer, files, []chaincfg.Checkpoint{{Height: 5, Hash: &chainhash.Hash{}}}, tc.dryRun, tc.limit, tc.workers, &out)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			seen := files
			if tc.limit > 0 {
				seen = files[:tc.limit]
			}

			want := make([]string, 0, len(seen))
			for _, file := range seen {
				want = append(want, fmt.Sprintf("%t 5 %s", tc.dryRun, file.hash))
			}

			require.ElementsMatch(t, want, trimmer.calls, "each file once, with the dry-run flag")

			for _, line := range tc.wantOut {
				require.Contains(t, out.String(), line)
			}
		})
	}
}

// TestTrimExternalTxsExecute pins that the command lists the directory the store's URL names, and
// refuses a store it cannot convert before it opens anything.
func TestTrimExternalTxsExecute(t *testing.T) {
	dir := t.TempDir()
	hash := chainhash.HashH([]byte("execute"))
	sub := filepath.Join(dir, hash.String()[:2])
	require.NoError(t, os.MkdirAll(sub, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(sub, hash.String()+".tx"), make([]byte, 10), 0o600))

	require.Contains(t, commandHelp, "trim-external-txs")
	require.Equal(t, trimExternalTxsLongHelp, commandLongHelp["trim-external-txs"])

	// The stored chain is genesis and one block, the network's only checkpoint.
	chain := newMinedSetAuditHarness(t)
	block, _ := chain.storeBlock(false, true)

	chainBefore := openCheckpointChain
	t.Cleanup(func() { openCheckpointChain = chainBefore })

	openCheckpointChain = func(ulogger.Logger, *settings.Settings) (checkpointChain, error) {
		return chain.chain, nil
	}

	storeURL := "aerospike://localhost:3000/utxo-store?set=utxo&externalStore=file://" + dir

	cases := []struct {
		name       string
		storeURL   string
		checkpoint *chainhash.Hash
		wantCalls  []string
		wantErr    bool
	}{
		{"converts the files in the store's directory", storeURL, block.Hash(), []string{"false 1 " + hash.String()}, false},
		{"no checkpoint on the stored chain", storeURL, &chainhash.Hash{0x01}, nil, true},
		{"no utxo store", "", block.Hash(), nil, true},
		{"not an aerospike store", "postgres://localhost:5432/utxo", block.Hash(), nil, true},
		{"no external store", "aerospike://localhost:3000/utxo-store?set=utxo", block.Hash(), nil, true},
		{"missing directory", "aerospike://localhost:3000/utxo-store?set=utxo&externalStore=file://" + filepath.Join(dir, "missing"), block.Hash(), nil, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.UtxoStore.UtxoStore = nil

			params := *tSettings.ChainCfgParams
			params.Checkpoints = []chaincfg.Checkpoint{{Height: 1, Hash: tc.checkpoint}}
			tSettings.ChainCfgParams = &params

			if tc.storeURL != "" {
				storeURL, err := url.Parse(tc.storeURL)
				require.NoError(t, err)

				tSettings.UtxoStore.UtxoStore = storeURL
			}

			trimmer := &fakeTrimmer{outcomes: map[chainhash.Hash]aerospike.TrimExternalOutcome{hash: aerospike.TrimExternalTrimmed}}

			openBefore := openExternalTxTrimmer
			t.Cleanup(func() { openExternalTxTrimmer = openBefore })

			openExternalTxTrimmer = func(context.Context, ulogger.Logger, *settings.Settings, *url.URL) (externalTxTrimmer, error) {
				return trimmer, nil
			}

			fs := flag.NewFlagSet("trim-external-txs", flag.ContinueOnError)

			var out bytes.Buffer

			err := trimExternalTxsExecute(ulogger.TestLogger{}, tSettings, registerTrimExternalTxsFlags(fs), &out)(nil)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Contains(t, out.String(), "trimmed: 1")
			}

			require.Equal(t, tc.wantCalls, trimmer.calls)
		})
	}
}
