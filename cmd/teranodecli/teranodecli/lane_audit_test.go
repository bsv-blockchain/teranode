package teranodecli

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"net/url"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/settings"
	blockchainstore "github.com/bsv-blockchain/teranode/stores/blockchain"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	utxoaerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	aerospiketest "github.com/bsv-blockchain/teranode/test/utils/aerospike"
	tpostgres "github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lane/audit"
	"github.com/bsv-blockchain/teranode/util/lane/backfill"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func roaringOf(positions ...uint64) *roaring64.Bitmap { return roaring64.BitmapOf(positions...) }

// scanOf is a store scan that finds one record mined in blockID at lane 3 position own.
func scanOf(blockID uint32, own uint64) laneAuditScan {
	return func(_ context.Context, chain *audit.Chain, _ *backfill.SourceIndex) (*audit.Tally, error) {
		tally := audit.NewTally(chain)
		tally.Scope = []string{"test store"}
		tally.Add(audit.Record{Kind: "test", Own: lane.Pack(3, own), BlockIDs: []uint32{blockID}, Parents: audit.ParentsPresent})

		return tally, nil
	}
}

// TestRunLaneAudit runs the walk and the rows check against a real blockchain store: genesis, a
// block whose rows list lane 3 position 5, and in the gap case a block marked mined_set with no rows
// and one whose stored row the store refuses.
func TestRunLaneAudit(t *testing.T) {
	type record struct {
		block int // index into the stored blocks
		own   uint64
	}

	cases := []struct {
		name       string
		gaps       bool // store a block with no rows and one with a row running from 9 down to 1
		moved      bool
		switched   bool // the best block changes to another block at the same height
		failed     int  // reads the scan counts as failed
		converted  bool // a conversion segment is recorded
		records    []record
		wantErr    string
		wantHeight string
		wantOut    []string
	}{
		{name: "the rows list the position", records: []record{{0, 5}}, wantHeight: "at height 1; 2 main-chain blocks from height 0",
			wantOut: []string{string(audit.CoverCovered)}},
		{name: "the rows miss the position", records: []record{{0, 9}}, wantErr: "found 1 faults", wantHeight: "at height 1; 2 main-chain blocks from height 0",
			wantOut: []string{"lane 3 position 9"}},
		{name: "the best block moved", records: []record{{0, 5}}, moved: true, wantErr: "teranode is running", wantHeight: "at height 1; 2 main-chain blocks from height 0"},
		{name: "the best block switched at the same height", records: []record{{0, 5}}, switched: true, wantErr: "teranode is running", wantHeight: "at height 1; 2 main-chain blocks from height 0"},
		{name: "a block without rows and a block whose rows the store refuses", gaps: true, records: []record{{0, 5}, {0, 9}, {2, 4}},
			wantErr: "found 4 faults", wantHeight: "at height 3; 4 main-chain blocks from height 0",
			wantOut: []string{"lane 3 position 9", string(audit.CoverCovered), string(audit.BlocksGapMined), string(audit.BlocksBadRows) + ": ",
				"lane 3 map row"}},
		{name: "a read failed", records: []record{{0, 5}}, failed: 2, wantErr: "is incomplete: 2 reads failed, one of them: ", wantHeight: "at height 1; 2 main-chain blocks from height 0",
			wantOut: []string{"incomplete: 2 reads failed"}},
		{name: "a fault and a failed read", records: []record{{0, 9}}, failed: 1, wantErr: "found 1 faults, and 1 reads failed", wantHeight: "at height 1; 2 main-chain blocks from height 0"},
		{name: "a conversion segment is recorded", records: []record{{0, 5}}, converted: true, wantHeight: "at height 1; 2 main-chain blocks from height 0",
			wantOut: []string{"1 lane conversion segments recorded, so the store is judged as converted"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newMinedSetAuditHarness(t)
			_, first := h.storeBlock(true, true)
			blocks := []uint32{first}

			rows, err := lane.BuildMapRows(3, roaringOf(5))
			require.NoError(t, err)
			require.NoError(t, h.chain.InsertLaneMapRows(h.ctx, first, rows))

			if tc.gaps {
				_, second := h.storeBlock(true, true)
				_, third := h.storeBlock(true, true)
				blocks = append(blocks, second, third)

				_, err = h.chain.GetDB().ExecContext(h.ctx, fmt.Sprintf("INSERT INTO lane_map (block_id, lane, first, last, first_hole, tag, hole_data) VALUES (%d, 3, 9, 1, 0, 0, NULL)", third))
				require.NoError(t, err)
			}

			if tc.converted {
				header, _, err := h.chain.GetBestBlockHeaderUncached(h.ctx)
				require.NoError(t, err)
				require.NoError(t, h.chain.InsertLaneConversionSegment(h.ctx, lane.ConversionSegment{ID: 1, First: 2, PrefixLast: 1, Last: 1, SourceTipBlockID: first, SourceTipHash: *header.Hash()}))
			}

			scan := func(_ context.Context, chain *audit.Chain, _ *backfill.SourceIndex) (*audit.Tally, error) {
				require.Equal(t, tc.converted, chain.Namespace != nil, "the audit checks the recorded segments")

				for _, id := range blocks {
					require.True(t, chain.OnMain(id))
				}

				tally := audit.NewTally(chain)
				tally.Scope = []string{"test store"}

				for _, r := range tc.records {
					tally.Add(audit.Record{Kind: "test", Own: lane.Pack(3, r.own), BlockIDs: []uint32{blocks[r.block]}, Parents: audit.ParentsPresent})
				}

				for range tc.failed {
					tally.ReadFailed(audit.PageMasterUnread, errors.NewStorageError("timed out"))
				}

				return tally, nil
			}

			if tc.moved {
				// A block stored while the scan runs moves the best block.
				inner := scan
				scan = func(ctx context.Context, chain *audit.Chain, numbering *backfill.SourceIndex) (*audit.Tally, error) {
					h.storeBlock(true, true)
					return inner(ctx, chain, numbering)
				}
			}

			var chainSrc laneAuditChain = h.chain
			if tc.switched {
				chainSrc = &switchedTipChain{laneAuditChain: h.chain}
			}

			var out bytes.Buffer
			err = runLaneAudit(h.ctx, chainSrc, scan, 0, 5, &out)

			if tc.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.wantErr, out.String())
			}

			require.Contains(t, out.String(), tc.wantHeight)

			for _, want := range tc.wantOut {
				require.Contains(t, out.String(), want)
			}

			if tc.wantOut != nil {
				require.Contains(t, out.String(), "scope: test store")
			}

			if tc.gaps {
				require.Regexp(t, regexp.QuoteMeta(string(audit.CoverBadRow))+` +1\n`, out.String())
			}
		})
	}
}

// switchedTipChain answers every read of the best block after the first with another block at the
// same height, as a reorg to a sibling block would.
type switchedTipChain struct {
	laneAuditChain
	reads int
}

func (c *switchedTipChain) GetBestBlockHeaderUncached(ctx context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	header, meta, err := c.laneAuditChain.GetBestBlockHeaderUncached(ctx)
	if c.reads++; err != nil || c.reads == 1 {
		return header, meta, err
	}

	sibling := *header
	sibling.Nonce++

	return &sibling, meta, nil
}

// teranode-cli dispatches audit-lane-coverage to this command: its --help prints the long help.
func TestLaneAuditIsDispatched(t *testing.T) {
	if startCLIChild() {
		return
	}

	out, err := runCLIChild("TestLaneAuditIsDispatched", laneAuditCommand, "--help")
	require.NoError(t, err, out)
	require.Contains(t, out, "Usage of "+laneAuditCommand)
	require.Contains(t, out, "writes none of its records")
}

// The command's Aerospike scan numbers into the conversion's index: a record without a position,
// mined in a main-chain block, is numbered in that block.
func TestLaneAuditScanForAerospikeNumbers(t *testing.T) {
	containerURL, cleanup, err := aerospiketest.InitAerospikeContainer()
	if err != nil {
		if cleanup != nil {
			_ = cleanup()
		}

		t.Skipf("Aerospike container not available: %v", err)
	}

	t.Cleanup(func() { _ = cleanup() })

	ctx := context.Background()

	u, err := url.Parse(containerURL)
	require.NoError(t, err)

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.UtxoStore = u

	store, err := utxoaerospike.New(ctx, ulogger.TestLogger{}, tSettings, u)
	require.NoError(t, err)

	tx := bt.NewTx()
	require.NoError(t, tx.From("4ff7de8f0b6d5c4a3e2f1d0c9b8a7968574635241302f1e0d9c8b7a695847362", 7, "51", 10_000))
	require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 9_000))
	tx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{bscript.OpTRUE})

	_, err = store.Create(ctx, tx, 100, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 11, BlockHeight: 100, OnLongestChain: true}))
	require.NoError(t, err)

	f := registerLaneAuditFlags(flag.NewFlagSet("x", flag.ContinueOnError))

	scan, release, err := laneAuditScanFor(ctx, ulogger.TestLogger{}, tSettings, f, func(string) {})
	require.NoError(t, err)
	t.Cleanup(release)

	index, err := backfill.OpenSourceIndex(filepath.Join(t.TempDir(), "index"))
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, index.Close()) })

	chain := audit.NewChain([]audit.Block{{ID: 1, Height: 0}, {ID: 11, Height: 100, Hash: chainhash.Hash{11}}}, 0)

	tally, err := scan(ctx, chain, index)
	require.NoError(t, err)
	require.Positive(t, tally.Counts[audit.NumberInBlock], "counts %v", tally.Counts)

	// The conversion numbers its manifest from the index, not the tally.
	m, err := backfill.CreateManifest(filepath.Join(t.TempDir(), "manifest"), backfill.Header{Segment: 1, First: 2, SourceTipBlockID: 11, SourceTipHash: chainhash.Hash{11}})
	require.NoError(t, err)

	t.Cleanup(func() { _ = m.Close() })

	_, err = index.Number(ctx, m, chain, backfill.MemorySeen{})
	require.NoError(t, err)

	inBlock, err := m.BlockTxIDs(0)
	require.NoError(t, err)
	require.Contains(t, inBlock, *tx.TxIDChainHash())
}

// The Aerospike scan reads with the store's configured read policy, and a conversion's scan numbers
// into its index.
func TestLaneAuditAerospikeOptions(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	f := registerLaneAuditFlags(flag.NewFlagSet("x", flag.ContinueOnError))

	opts := laneAuditAerospikeOptions(tSettings, f, []int{0, 1}, nil, nil)
	require.Equal(t, util.GetAerospikeReadPolicy(tSettings), opts.ReadPolicy)
	require.Equal(t, []int{0, 1}, opts.Partitions)
	require.Nil(t, opts.Numbering, "the audit numbers nothing")

	index, err := backfill.OpenSourceIndex(filepath.Join(t.TempDir(), "index"))
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, index.Close()) })

	opts = laneAuditAerospikeOptions(tSettings, f, []int{0, 1}, nil, index)
	require.Same(t, index, opts.Numbering)
}

// The command reads only an Aerospike or utxoset store, and checks its flags before it opens anything.
func TestLaneAuditRefusesBeforeOpening(t *testing.T) {
	restore := newLaneAuditBlockchainStore
	t.Cleanup(func() { newLaneAuditBlockchainStore = restore })
	opened := false
	newLaneAuditBlockchainStore = func(ulogger.Logger, *url.URL, *settings.Settings) (blockchainstore.Store, error) {
		opened = true
		return nil, errors.NewProcessingError("not opened")
	}

	cases := []struct {
		name      string
		store     string
		args      []string
		flags     []string
		wantErr   string
		oldSchema bool
	}{
		{name: "no store", wantErr: "needs a utxostore setting"},
		{name: "another store", store: "sqlite:///utxo", wantErr: "not sqlite"},
		{name: "partitions past the last", store: "aerospike://localhost:3000/test", flags: []string{"--from-partition", "4095", "--partitions", "2"}, wantErr: "not within 0 to 4095"},
		{name: "no aerospike namespace", store: "aerospike://localhost:3000", wantErr: "names no namespace"},
		{name: "workers above limit", store: "aerospike://localhost:3000/test", flags: []string{"--workers", "65"}, wantErr: "--workers"},
		{name: "64 workers pass the limit", store: "aerospike://localhost:3000", flags: []string{"--workers", "64"}, wantErr: "names no namespace"},
		{name: "an unreachable aerospike cluster", store: "aerospike://127.0.0.1:1/test", wantErr: "could not connect to aerospike"},
		{name: "an argument", store: "utxoset://localhost/x", args: []string{"extra"}, wantErr: "takes no arguments"},
		{name: "a height past uint32", store: "utxoset://localhost/x", flags: []string{"--from-height", "4294967296"}, wantErr: "not a block height"},
		{name: "an unknown table", store: "utxoset://localhost/x", flags: []string{"--tables", "tx_mined,utxos"}, wantErr: "\"utxos\" is not one of"},
		{name: "a table listed twice", store: "utxoset://localhost/x", flags: []string{"--tables", "utxo,utxo"}, wantErr: "listed twice"},
		{name: "an unreachable utxoset database", store: "utxoset://nobody:none@127.0.0.1:1/missing?connect_timeout=1", wantErr: "reach the database"},
		{name: "old utxoset schema", oldSchema: true, flags: []string{"--tables", "tx_mined"}, wantErr: "has no lane_position column"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opened = false
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.UtxoStore.UtxoStore = nil
			if tc.oldSchema {
				dsn, cleanup, err := tpostgres.SetupTestPostgresContainer()
				if err != nil {
					test.SkipIfContainerUnavailable(t, err)
					require.NoError(t, err)
				}
				t.Cleanup(func() { require.NoError(t, cleanup()) })
				conn, err := pgx.Connect(context.Background(), dsn)
				require.NoError(t, err)
				_, err = conn.Exec(context.Background(), "CREATE TABLE tx_mined (txid bytea)")
				require.NoError(t, err)
				require.NoError(t, conn.Close(context.Background()))
				u, err := url.Parse(dsn)
				require.NoError(t, err)
				u.Scheme = "utxoset"
				tSettings.UtxoStore.UtxoStore = u
			}

			if tc.store != "" {
				u, err := url.Parse(tc.store)
				require.NoError(t, err)
				tSettings.UtxoStore.UtxoStore = u
			}

			fs := flag.NewFlagSet(laneAuditCommand, flag.ContinueOnError)
			f := registerLaneAuditFlags(fs)
			require.NoError(t, fs.Parse(tc.flags))

			err := laneAuditExecute(ulogger.TestLogger{}, tSettings, f, &bytes.Buffer{})(tc.args)
			require.False(t, opened, "the blockchain store opened before the flags and schema were checked")
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

// The blockchain store opens with a lock timeout on PostgreSQL, so its schema steps cannot queue
// behind another session's lock; the settings' own URL is left as it was.
func TestLaneAuditStoreURLBoundsLockWaits(t *testing.T) {
	pg, err := url.Parse("postgres://user:pass@db:5432/blockchain?sslmode=disable")
	require.NoError(t, err)

	got := laneAuditStoreURL(pg)
	require.Equal(t, laneAuditLockTimeout, got.Query().Get("lock_timeout"))
	require.Equal(t, "disable", got.Query().Get("sslmode"))
	require.Empty(t, pg.Query().Get("lock_timeout"))

	sqlite, err := url.Parse("sqlite:///blockchain")
	require.NoError(t, err)
	require.Same(t, sqlite, laneAuditStoreURL(sqlite))

	// The command opens the store with the bounded URL.
	var opened *url.URL

	restore := newLaneAuditBlockchainStore
	t.Cleanup(func() { newLaneAuditBlockchainStore = restore })
	newLaneAuditBlockchainStore = func(_ ulogger.Logger, u *url.URL, _ *settings.Settings) (blockchainstore.Store, error) {
		opened = u
		return nil, errors.NewProcessingError("not opened in this test")
	}

	tSettings := &settings.Settings{}
	tSettings.BlockChain.StoreURL = pg

	_, err = openLaneAuditChain(ulogger.TestLogger{}, tSettings)
	require.Error(t, err)
	require.Equal(t, laneAuditLockTimeout, opened.Query().Get("lock_timeout"))
}

// A progress line never waits for the reader of the output: with the writer stalled, say returns
// at once and drops what does not fit; once the writer moves, stop delivers the queued lines.
func TestLaneAuditProgressNeverBlocksTheScan(t *testing.T) {
	out := &stalledWriter{release: make(chan struct{})}
	say, stop := laneAuditProgress(out)

	for i := range laneAuditProgressQueue * 4 {
		say(fmt.Sprintf("line %d\n", i))
	}

	close(out.release)
	stop()
	stop()

	require.LessOrEqual(t, out.lines, laneAuditProgressQueue+1)
	require.True(t, strings.HasPrefix(out.got.String(), "line 0\nline 1\n"), out.got.String())
}

// A line said after stop is written too, and the next stop waits for it: a command that scans twice
// prints the progress of both scans.
func TestLaneAuditProgressWorksAfterStop(t *testing.T) {
	out := &syncBuffer{}
	say, stop := laneAuditProgress(out)

	say("first\n")
	stop()
	require.Equal(t, "first\n", out.String())

	say("second\n")
	stop()
	stop()
	require.Equal(t, "first\nsecond\n", out.String())
}

// The command's scan never waits on a stalled reader of its progress lines.
func TestLaneAuditExecuteScanNeverWaitsOnOutput(t *testing.T) {
	h := newMinedSetAuditHarness(t)
	_, blockID := h.storeBlock(true, true)
	rows, err := lane.BuildMapRows(3, roaringOf(5))
	require.NoError(t, err)
	require.NoError(t, h.chain.InsertLaneMapRows(h.ctx, blockID, rows))

	restoreChain, restoreScan := openLaneAuditChain, pickLaneAuditScan
	t.Cleanup(func() { openLaneAuditChain, pickLaneAuditScan = restoreChain, restoreScan })

	openLaneAuditChain = func(ulogger.Logger, *settings.Settings) (laneAuditChain, error) { return h.chain, nil }
	scanned := make(chan struct{})
	released := false
	pickLaneAuditScan = func(_ context.Context, _ ulogger.Logger, _ *settings.Settings, _ *laneAuditFlags, say func(string)) (laneAuditScan, func(), error) {
		return func(ctx context.Context, c *audit.Chain, _ *backfill.SourceIndex) (*audit.Tally, error) {
			for range laneAuditProgressQueue * 4 {
				say("progress\n")
			}

			close(scanned)

			return scanOf(blockID, 5)(ctx, c, nil)
		}, func() { released = true }, nil
	}

	out := &stalledWriter{release: make(chan struct{}), only: "progress"}
	f := registerLaneAuditFlags(flag.NewFlagSet(laneAuditCommand, flag.ContinueOnError))
	done := make(chan error, 1)

	go func() { done <- laneAuditExecute(ulogger.TestLogger{}, test.CreateBaseTestSettings(t), f, out)(nil) }()

	select {
	case <-scanned:
	case <-time.After(10 * time.Second):
		t.Fatal("the scan waited on a stalled output")
	}

	close(out.release)
	require.NoError(t, <-done)
	require.Contains(t, out.got.String(), string(audit.CoverCovered))
	require.Error(t, h.chain.GetDB().PingContext(h.ctx), "the blockchain store is closed, so its background work stops before exit")
	require.True(t, released, "what the scan opened is released")
}

// stalledWriter holds every write until release is closed; with only set, only writes that start
// with that text wait.
type stalledWriter struct {
	release chan struct{}
	only    string
	mu      sync.Mutex
	lines   int
	got     bytes.Buffer
}

func (w *stalledWriter) Write(p []byte) (int, error) {
	if w.only == "" || bytes.HasPrefix(p, []byte(w.only)) {
		<-w.release
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	w.lines++
	w.got.Write(p)

	return len(p), nil
}
