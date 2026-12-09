package teranodecli

import (
	"bytes"
	"context"
	"flag"
	"net/url"
	"testing"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/settings"
	blockchainstore "github.com/bsv-blockchain/teranode/stores/blockchain"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lane/audit"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// laneAuditFakeChain is a one-block main chain, block ID 1 at height 0, whose best block can move
// to another header after the first read.
type laneAuditFakeChain struct {
	header, moved *model.BlockHeader
	bestReads     int
	rows          []lane.MapRow
}

func newLaneAuditFakeChain() *laneAuditFakeChain {
	return &laneAuditFakeChain{header: &model.BlockHeader{Version: 1, HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{1}}}
}

func (f *laneAuditFakeChain) GetBestBlockHeaderUncached(context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	f.bestReads++
	if f.moved != nil && f.bestReads > 1 {
		return f.moved, &model.BlockHeaderMeta{ID: 2, Height: 1}, nil
	}

	return f.header, &model.BlockHeaderMeta{ID: 1, Height: 0, MinedSet: true}, nil
}

func (f *laneAuditFakeChain) GetBlockHeadersByParentLinks(context.Context, *chainhash.Hash, uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	return []*model.BlockHeader{f.header}, []*model.BlockHeaderMeta{{ID: 1, Height: 0, MinedSet: true}}, nil
}

func (f *laneAuditFakeChain) LaneMapRows(context.Context, uint32) ([]lane.MapRow, error) {
	return f.rows, nil
}

func roaringOf(positions ...uint64) *roaring64.Bitmap { return roaring64.BitmapOf(positions...) }

// scanOf is a store scan that finds one record mined in block 1 at lane 3 position own.
func scanOf(own uint64) laneAuditScan {
	return func(_ context.Context, chain *audit.Chain) (*audit.Tally, error) {
		tally := audit.NewTally(chain)
		tally.Scope = []string{"test store"}
		tally.Add(audit.Record{Kind: "test", Own: lane.Pack(3, own), BlockIDs: []uint32{1}, Parents: audit.ParentsPresent})

		return tally, nil
	}
}

func TestRunLaneAudit(t *testing.T) {
	cases := []struct {
		name    string
		moved   bool
		own     uint64
		wantErr string
		wantOut string
	}{
		{name: "the rows list the position", own: 5, wantOut: string(audit.CoverCovered)},
		{name: "the rows miss the position", own: 9, wantErr: "found 1 faults", wantOut: "lane 3 position 9"},
		{name: "the best block moved", own: 5, moved: true, wantErr: "teranode is running"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			chain := newLaneAuditFakeChain()
			rows, err := lane.BuildMapRows(3, roaringOf(5))
			require.NoError(t, err)
			chain.rows = rows

			if tc.moved {
				chain.moved = &model.BlockHeader{Version: 1, HashPrevBlock: chain.header.Hash(), HashMerkleRoot: &chainhash.Hash{2}}
			}

			var out bytes.Buffer
			err = runLaneAudit(context.Background(), chain, scanOf(tc.own), 0, 5, &out)

			if tc.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.wantErr)
			}

			require.Contains(t, out.String(), "at height 0; 1 main-chain blocks from height 0")

			if tc.wantOut != "" {
				require.Contains(t, out.String(), tc.wantOut)
				require.Contains(t, out.String(), "scope: test store")
			}
		})
	}
}

// teranode-cli dispatches audit-lane-coverage to this command: its --help prints the long help.
func TestLaneAuditIsDispatched(t *testing.T) {
	if startCLIChild() {
		return
	}

	out, err := runCLIChild("TestLaneAuditIsDispatched", laneAuditCommand, "--help")
	require.NoError(t, err, out)
	require.Contains(t, out, "Usage of "+laneAuditCommand)
	require.Contains(t, out, "writes nothing to it")
}

// The command reads only an Aerospike or utxoset store, and checks its flags before it opens anything.
func TestLaneAuditRefusesBeforeOpening(t *testing.T) {
	cases := []struct {
		name    string
		store   string
		args    []string
		flags   []string
		wantErr string
	}{
		{name: "no store", wantErr: "needs a utxostore setting"},
		{name: "another store", store: "sqlite:///utxo", wantErr: "not sqlite"},
		{name: "partitions past the last", store: "aerospike://localhost:3000/test", flags: []string{"--from-partition", "4095", "--partitions", "2"}, wantErr: "not within 0 to 4095"},
		{name: "an argument", store: "utxoset://localhost/x", args: []string{"extra"}, wantErr: "takes no arguments"},
		{name: "a height past uint32", store: "utxoset://localhost/x", flags: []string{"--from-height", "4294967296"}, wantErr: "not a block height"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.UtxoStore.UtxoStore = nil

			if tc.store != "" {
				u, err := url.Parse(tc.store)
				require.NoError(t, err)
				tSettings.UtxoStore.UtxoStore = u
			}

			fs := flag.NewFlagSet(laneAuditCommand, flag.ContinueOnError)
			f := registerLaneAuditFlags(fs)
			require.NoError(t, fs.Parse(tc.flags))

			err := laneAuditExecute(ulogger.TestLogger{}, tSettings, f, &bytes.Buffer{})(tc.args)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

// A utxoset store gets the read-only pool scan, which fails cleanly when the database is not there.
func TestLaneAuditScanForUtxoset(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	u, err := url.Parse("utxoset://nobody:none@127.0.0.1:1/missing?connect_timeout=1")
	require.NoError(t, err)
	tSettings.UtxoStore.UtxoStore = u

	fs := flag.NewFlagSet(laneAuditCommand, flag.ContinueOnError)
	scan, err := laneAuditScanFor(ulogger.TestLogger{}, tSettings, registerLaneAuditFlags(fs), &bytes.Buffer{})
	require.NoError(t, err)

	_, err = scan(context.Background(), audit.NewChain(nil, 0))
	require.ErrorContains(t, err, "reach the database")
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

	for range laneAuditProgressQueue * 4 {
		say("line\n")
	}

	close(out.release)
	stop()
	stop()

	require.LessOrEqual(t, out.lines, laneAuditProgressQueue+1)
	require.Positive(t, out.lines)
}

type stalledWriter struct {
	release chan struct{}
	lines   int
}

func (w *stalledWriter) Write(p []byte) (int, error) {
	<-w.release
	w.lines++

	return len(p), nil
}
