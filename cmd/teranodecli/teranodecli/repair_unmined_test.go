package teranodecli

import (
	"bytes"
	"context"
	"encoding/csv"
	"flag"
	"net/url"
	"strings"
	"testing"

	as "github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	utxosql "github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// repairChain knows the blocks in headers and puts the ids in mainChain on the main chain.
type repairChain struct {
	headers   map[chainhash.Hash]*model.BlockHeaderMeta
	mainChain map[uint32]bool
}

func (c repairChain) GetBlockHeader(_ context.Context, hash *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	meta, ok := c.headers[*hash]
	if !ok {
		return nil, nil, errors.NewBlockNotFoundError("no block %s", hash)
	}

	return &model.BlockHeader{}, meta, nil
}

func (c repairChain) CheckBlockIsInCurrentChain(_ context.Context, ids []uint32) (bool, error) {
	for _, id := range ids {
		if !c.mainChain[id] {
			return false, nil
		}
	}

	return true, nil
}

func (repairChain) GetBestHeightAndTime(context.Context) (uint32, uint32, error) {
	return 200, 0, nil
}

// recordingRemover holds the transactions in held, records each RemoveTx and fails the hashes in fail.
type recordingRemover struct {
	held    []chainhash.Hash
	removed []chainhash.Hash
	fail    map[chainhash.Hash]bool
}

func (r *recordingRemover) GetTransactionHashes(context.Context) ([]string, error) {
	held := make([]string, len(r.held))
	for i := range r.held {
		held[i] = r.held[i].String()
	}

	return held, nil
}

func (r *recordingRemover) RemoveTx(_ context.Context, hash *chainhash.Hash) error {
	if r.fail[*hash] {
		return errors.NewServiceError("block assembly down")
	}

	r.removed = append(r.removed, *hash)

	return nil
}

// newRepairStore returns an empty SQLite UTXO store and a function that creates an unmined transaction in it.
func newRepairStore(t *testing.T, name string) (*utxosql.Store, func(seed uint32) chainhash.Hash) {
	t.Helper()

	ctx := context.Background()

	u, err := url.Parse("sqlitememory:///" + name)
	require.NoError(t, err)

	store, err := utxosql.New(ctx, ulogger.TestLogger{}, test.CreateBaseTestSettings(t), u)
	require.NoError(t, err)

	newTx := func(seed uint32) chainhash.Hash {
		tx := bt.NewTx()
		require.NoError(t, tx.From("4ff7de8f0b6d5c4a3e2f1d0c9b8a7968574635241302f1e0d9c8b7a695847362", seed, "51", 10_000))
		require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 9_000))
		tx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{bscript.OpTRUE})

		_, createErr := store.Create(ctx, tx, 100)
		require.NoError(t, createErr)

		return *tx.TxIDChainHash()
	}

	return store, newTx
}

// --apply marks mined only a record that still has the unmined mark and no block id, and only in a block
// on the main chain; check-only writes nothing; each marked transaction is removed from block assembly.
func TestApplyUnminedRepair(t *testing.T) {
	ctx := context.Background()
	store, newTx := newRepairStore(t, "apply_unmined_repair")

	stale, stale2, mined, offChain := newTx(1), newTx(2), newTx(3), newTx(4)
	absent := chainhash.Hash{0xab}
	mainBlock, sideBlock, unknownBlock := chainhash.Hash{0x01}, chainhash.Hash{0x02}, chainhash.Hash{0x03}

	_, err := store.SetMinedMulti(ctx, []*chainhash.Hash{&mined}, utxostore.MinedBlockInfo{BlockID: 9, BlockHeight: 101, OnLongestChain: true})
	require.NoError(t, err)

	chain := repairChain{
		headers: map[chainhash.Hash]*model.BlockHeaderMeta{
			mainBlock: {ID: 5, Height: 101},
			sideBlock: {ID: 6, Height: 101},
		},
		mainChain: map[uint32]bool{5: true, 9: true},
	}

	lines := []repairUnminedLine{
		{txID: stale, blockHash: mainBlock},
		{txID: stale2, blockHash: mainBlock},
		{txID: mined, blockHash: mainBlock},
		{txID: absent, blockHash: mainBlock},
		{txID: offChain, blockHash: sideBlock},
		{txID: offChain, blockHash: unknownBlock},
	}

	var out bytes.Buffer

	err = applyUnminedRepair(ctx, chain, store, nil, lines, true, 1000, &out)
	require.ErrorContains(t, err, "2 in a refused block")
	require.Contains(t, out.String(), "6 line(s): 2 would be marked, 1 already mined, 1 not found, 2 in a refused block, 0 failed")
	require.Contains(t, out.String(), "REFUSED   block "+sideBlock.String()+": not on the main chain")
	require.Contains(t, out.String(), "REFUSED   block "+unknownBlock.String()+": not found")
	require.Contains(t, out.String(), "SKIPPED   "+mined.String()+": has_block_ids")
	require.Contains(t, out.String(), "SKIPPED   "+absent.String()+": not_found")

	meta, err := store.Get(ctx, &stale)
	require.NoError(t, err)
	require.Empty(t, meta.BlockIDs, "check-only writes nothing")
	require.NotZero(t, meta.UnminedSince)

	other := chainhash.Hash{0xcd}
	remover := &recordingRemover{held: []chainhash.Hash{stale, stale2, mined, other}, fail: map[chainhash.Hash]bool{stale2: true}}

	out.Reset()

	err = applyUnminedRepair(ctx, chain, store, remover, lines[:4], false, 1000, &out)
	require.ErrorContains(t, err, "1 removal(s) failed")
	require.Contains(t, out.String(), "BLOCKASM  holds 4 transaction(s), 3 of them mined per the file")
	require.Contains(t, out.String(), "4 line(s): 2 marked, 1 already mined, 1 not found, 0 in a refused block, 0 failed; 3 held by block assembly, 2 removed, 1 removals failed")
	require.Equal(t, []chainhash.Hash{mined, stale}, remover.removed, "the file's mined transactions block assembly holds, and nothing else")

	for _, hash := range []chainhash.Hash{stale, stale2} {
		meta, err = store.Get(ctx, &hash)
		require.NoError(t, err)
		require.Equal(t, []uint32{5}, meta.BlockIDs)
		require.Equal(t, []uint32{101}, meta.BlockHeights)
		require.Zero(t, meta.UnminedSince, "a main-chain mark clears the unmined mark")
	}

	meta, err = store.Get(ctx, &mined)
	require.NoError(t, err)
	require.Equal(t, []uint32{9}, meta.BlockIDs, "an already mined record keeps its block")

	// A second run finds nothing left to mark and succeeds.
	out.Reset()
	remover = &recordingRemover{held: []chainhash.Hash{stale2}}

	require.NoError(t, applyUnminedRepair(ctx, chain, store, remover, lines[:3], false, 1000, &out))
	require.Contains(t, out.String(), "3 line(s): 0 marked, 3 already mined")
	require.Equal(t, []chainhash.Hash{stale2}, remover.removed, "a rerun removes what an earlier run marked")

	// A cancelled run stops before its first block.
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	require.Error(t, applyUnminedRepair(cancelled, chain, store, nil, lines, false, 1000, &out))
}

// --list writes the header and one line per unmined record; a mined record is not listed.
func TestListUnmined(t *testing.T) {
	ctx := context.Background()
	store, newTx := newRepairStore(t, "list_unmined")

	unmined, mined := newTx(1), newTx(2)

	_, err := store.SetMinedMulti(ctx, []*chainhash.Hash{&mined}, utxostore.MinedBlockInfo{BlockID: 5, BlockHeight: 101, OnLongestChain: true})
	require.NoError(t, err)

	var out bytes.Buffer

	n, err := listUnmined(ctx, store, &out)
	require.NoError(t, err)
	require.Equal(t, 1, n)

	rows, err := csv.NewReader(&out).ReadAll()
	require.NoError(t, err)
	require.Equal(t, unminedListHeader, rows[0])
	require.Len(t, rows, 2)
	require.Equal(t, unmined.String(), rows[1][0])
	require.Equal(t, "100", rows[1][1])
	require.Empty(t, rows[1][2])
}

// An Aerospike record's bins become a list row, whatever integer and bool types the client returns.
func TestUnminedRowFromBins(t *testing.T) {
	txID := chainhash.Hash{0x11, 0x22}

	row, err := unminedRowFromBins(as.BinMap{
		"txID": txID.CloneBytes(), "unminedSince": 735246, "blockIDs": []interface{}{7, int64(8)}, "locked": true,
		"external": 1, "conflicting": int64(0), "totalUtxos": int64(3), "spentUtxos": 2, "deleteAtHeight": nil,
	})
	require.NoError(t, err)
	require.Equal(t, []string{txID.String(), "735246", "7 8", "true", "true", "false", "3", "2", "0"}, row.fields())

	_, err = unminedRowFromBins(as.BinMap{"unminedSince": 1})
	require.ErrorContains(t, err, "no txid bin")

	_, err = unminedRowFromBins(as.BinMap{"txID": []byte{1, 2}})
	require.ErrorContains(t, err, "bad txid bin")
}

// The --apply file is txid,block hash per line, with an optional header; a bad line names its number.
func TestParseRepairUnminedLines(t *testing.T) {
	txID, blockHash := chainhash.Hash{0x01}, chainhash.Hash{0x02}

	lines, err := parseRepairUnminedLines(strings.NewReader("txid,block_hash\n" + txID.String() + "," + blockHash.String() + "\n"))
	require.NoError(t, err)
	require.Equal(t, []repairUnminedLine{{txID: txID, blockHash: blockHash}}, lines)

	for input, want := range map[string]string{
		txID.String() + "\n":                     "line 1: want txid,block hash",
		"zz," + blockHash.String() + "\n":        "line 1: bad txid",
		txID.String() + ",zz\n":                  "line 1: bad block hash",
		"txid,block\n" + txID.String() + ",zz\n": "line 2: bad block hash",
	} {
		_, err = parseRepairUnminedLines(strings.NewReader(input))
		require.ErrorContains(t, err, want, input)
	}
}

// The command takes exactly one of --list and --apply, and the --apply options only with --apply.
func TestRepairUnminedFlags(t *testing.T) {
	for args, want := range map[string]string{
		"":                    "exactly one of --list and --apply",
		"-list a -apply b":    "exactly one of --list and --apply",
		"-list a -check-only": "go with --apply",
		"-apply b -check-only -remove-from-block-assembly": "cannot remove from block assembly",
		"-apply b -remove-rate 0":                          "--remove-rate must be at least 1",
	} {
		fs := flag.NewFlagSet(repairUnminedCommand, flag.ContinueOnError)
		f := registerRepairUnminedFlags(fs)
		require.NoError(t, fs.Parse(strings.Fields(args)))

		err := repairUnminedExecute(ulogger.TestLogger{}, test.CreateBaseTestSettings(t), f, &bytes.Buffer{})(nil)
		require.ErrorContains(t, err, want, args)
	}

	for _, args := range []string{"-list a", "-apply b", "-apply b -check-only", "-apply b -remove-from-block-assembly"} {
		fs := flag.NewFlagSet(repairUnminedCommand, flag.ContinueOnError)
		f := registerRepairUnminedFlags(fs)
		require.NoError(t, fs.Parse(strings.Fields(args)))
		require.NoError(t, f.validate(), args)
	}

	require.NotEmpty(t, commandHelp[repairUnminedCommand])
	require.Equal(t, repairUnminedLongHelp, commandLongHelp[repairUnminedCommand])
}

// Start reaches the command: --help prints its flags, and a run without a mode reaches its Execute.
func TestRepairUnminedIsDispatched(t *testing.T) {
	if startCLIChild() {
		return
	}

	out, err := runCLIChild("TestRepairUnminedIsDispatched", repairUnminedCommand, "--help")
	require.NoError(t, err, out)
	require.Regexp(t, "(?m)^  -remove-from-block-assembly$", out)

	out, err = runCLIChild("TestRepairUnminedIsDispatched", repairUnminedCommand)
	require.Error(t, err)
	require.Contains(t, out, "exactly one of --list and --apply")
}
