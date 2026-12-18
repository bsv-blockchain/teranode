package utxoset

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ReferenceRetentionBlocks is the UTXO store retention (global_blockHeightRetention plus
// utxostore_blockHeightRetentionAdjustment) at which this store's widths and
// horizons were chosen: the partition widths, retentions, stamp depth and create-probe reach named
// by the constants of this package are their values at 288. At any other retention R a new
// database's widths, and the defaults derived from them, start from today's value x R / 288,
// rounded up; deriveHorizons applies the recorded widths, an explicit journal retention and the
// maturity on top. At 288 on a 288-wide database nothing moves.
const ReferenceRetentionBlocks = 288

// MinRetentionBlocks is the lowest UTXO store retention the store runs at, even with
// utxostore_allowRetentionBelowReorgDepth. The stamp depth follows the retention, and a reorg
// deeper than the stamp depth reaches UTXOs whose block is written on them for good, so the
// retention must cover the deepest fork the network can see. A scaling environment never forks
// deeper than 2.
const MinRetentionBlocks = 2

// MaxRetentionBlocks is the highest UTXO store retention the store runs at: the create
// probe's reach, about seven times the retention, must stay a height a postgres INTEGER holds.
const MaxRetentionBlocks = math.MaxInt32 / 8

// allowLowRetentionSetting is the setting that lets the store start with a value below its floor.
const allowLowRetentionSetting = "utxostore_allowRetentionBelowReorgDepth"

// PartitionWidths are the heights one partition of each height-partitioned table covers. They are
// a property of the database, fixed when its schema is first created, because a partition's name
// is its number, its first height divided by the width: a later width would misname every one.
type PartitionWidths struct {
	TxBody       uint32
	SpendJournal uint32 // conflict_children shares the journal's partitions
	TxMined      uint32
}

// ReferenceWidths are the widths at the reference retention, and the widths of every database
// created before the store recorded them.
var ReferenceWidths = PartitionWidths{
	TxBody:       TxBodyPartitionBlocks,
	SpendJournal: SpendJournalPartitionBlocks,
	TxMined:      TxMinedPartitionBlocks,
}

// WidthsFor is the widths a new database gets at retention r.
func WidthsFor(r uint32) PartitionWidths {
	return PartitionWidths{
		TxBody:       scaleBlocks(TxBodyPartitionBlocks, r),
		SpendJournal: scaleBlocks(SpendJournalPartitionBlocks, r),
		TxMined:      scaleBlocks(TxMinedPartitionBlocks, r),
	}
}

func (w PartitionWidths) String() string {
	return fmt.Sprintf("tx_body %d, spend_journal %d, tx_mined %d", w.TxBody, w.SpendJournal, w.TxMined)
}

// scaleBlocks is ref x r / ReferenceRetentionBlocks, rounded up, and never below one block.
func scaleBlocks(ref, r uint32) uint32 {
	v := (uint64(ref)*uint64(r) + ReferenceRetentionBlocks - 1) / ReferenceRetentionBlocks
	if v < 1 {
		return 1
	}

	return uint32(v) //nolint:gosec // r is at most MaxRetentionBlocks and ref at most 2016, so v fits
}

// roundUpTo rounds v up to a whole number of widths.
func roundUpTo(v, width uint32) uint32 {
	return (v + width - 1) / width * width
}

// retentionConfig is what the horizons are derived from.
type retentionConfig struct {
	// retention is the UTXO store retention, global_blockHeightRetention plus
	// utxostore_blockHeightRetentionAdjustment (settings.GetUtxoStoreBlockHeightRetention), the value
	// block assembly's deep-reorg halt and reset also use.
	retention      uint32
	global         uint32 // global_blockHeightRetention, for naming the settings in messages
	adjustment     int32  // utxostore_blockHeightRetentionAdjustment, for naming the settings in messages
	journalSetting uint32 // utxostore_spendJournalRetentionBlocks; 0 follows retention
	maturity       uint32 // the network's coinbase maturity
	allowLow       bool   // utxostore_allowRetentionBelowReorgDepth
}

// name names the retention by the settings that make it, so a refusal points at the one to change.
func (c retentionConfig) name() string {
	if c.adjustment == 0 {
		return fmt.Sprintf("global_blockHeightRetention=%d", c.retention)
	}

	return fmt.Sprintf("the UTXO store retention %d (global_blockHeightRetention=%d with utxostore_blockHeightRetentionAdjustment=%d)",
		c.retention, c.global, c.adjustment)
}

// horizons are the store's retention-derived heights, in blocks.
type horizons struct {
	retention        uint32
	bodyRetention    uint32
	journalRetention uint32
	// journalCap is the largest journal retention allowed: the create probe must reach past every
	// undo copy, and claimReach is sized for this one.
	journalCap uint32
	stampDepth uint32
	claimReach uint32
}

// belowFloor is one derived value below the depth the node needs it to cover.
type belowFloor struct {
	name         string
	value, floor uint32
	consequence  string
}

func (b belowFloor) String() string {
	return fmt.Sprintf("%s %d is below %d: %s", b.name, b.value, b.floor, b.consequence)
}

// deriveHorizons resolves the horizons at the configured retention against the database's widths.
// It returns a warning for each value it adjusted or let through below its floor, and refuses a
// retention outside the hard limits, or any value below its floor without the override.
//
// The journal retention is the explicit setting when there is one, otherwise the retention. An
// explicit value below MinSpendJournalRetentionBlocks is raised to it without the override, as it
// always was; then it is clamped to the cap; then the floor is checked on what is left, so a cap
// below the floor is a refusal and not a silent value.
func deriveHorizons(cfg retentionConfig, w PartitionWidths) (horizons, []string, error) {
	r := cfg.retention

	if r < MinRetentionBlocks {
		return horizons{}, nil, errors.NewConfigurationError(
			"[utxoset] %s is below %d, the lowest this store runs at even with %s=true: its stamp depth follows the retention and must cover the deepest fork",
			cfg.name(), MinRetentionBlocks, allowLowRetentionSetting)
	}

	if r > MaxRetentionBlocks {
		return horizons{}, nil, errors.NewConfigurationError(
			"[utxoset] %s is above %d, the highest this store runs at: its create probe reaches about seven retentions below the tip, and that must stay a height postgres can store",
			cfg.name(), MaxRetentionBlocks)
	}

	var warnings []string

	h := horizons{
		retention:     r,
		bodyRetention: r,
		journalCap:    scaleBlocks(MaxSpendJournalRetentionBlocks, r),
	}

	journal := r

	if cfg.journalSetting > 0 {
		journal = cfg.journalSetting

		if journal < MinSpendJournalRetentionBlocks && !cfg.allowLow {
			warnings = append(warnings, fmt.Sprintf(
				"utxostore_spendJournalRetentionBlocks=%d is below the %d-block reorg depth the node accepts; using %d",
				journal, MinSpendJournalRetentionBlocks, MinSpendJournalRetentionBlocks))
			journal = MinSpendJournalRetentionBlocks
		}
	}

	if journal > h.journalCap {
		warnings = append(warnings, fmt.Sprintf(
			"spend journal retention %d is above the %d the create probe covers at %s; using %d",
			journal, h.journalCap, cfg.name(), h.journalCap))
		journal = h.journalCap
	}

	if journal < MinRetentionBlocks {
		return horizons{}, nil, errors.NewConfigurationError(
			"[utxoset] utxostore_spendJournalRetentionBlocks=%d is below %d, the lowest this store runs at even with %s=true",
			journal, MinRetentionBlocks, allowLowRetentionSetting)
	}

	h.journalRetention = journal

	// Twice the maturity rounded up to a whole reference partition, scaled, then rounded up to a
	// whole partition of this database: the stamp works one partition at a time. With a maturity
	// of 100, every network's today, that is the retention itself on a database created at it.
	h.stampDepth = roundUpTo(scaleBlocks(StampDepthFor(cfg.maturity), r), w.TxMined)

	// The probe must reach past every undo copy, which lives up to the journal retention plus one
	// journal partition, and one tx_mined partition more because its floor is aligned down to one.
	h.claimReach = h.journalCap + w.SpendJournal + w.TxMined

	var low []belowFloor

	if h.journalRetention < MinSpendJournalRetentionBlocks {
		low = append(low, belowFloor{"spend journal retention", h.journalRetention, MinSpendJournalRetentionBlocks,
			fmt.Sprintf("a reorg deeper than %d blocks cannot be undone, because the undo copies of its spends are gone", h.journalRetention)})
	}

	if floor := 2 * cfg.maturity; h.stampDepth < floor {
		low = append(low, belowFloor{"stamp depth", h.stampDepth, floor,
			fmt.Sprintf("a reorg deeper than %d blocks reaches UTXOs whose block is already written on them for good", h.stampDepth)})
	}

	if len(low) == 0 {
		return h, warnings, nil
	}

	if !cfg.allowLow {
		parts := make([]string, len(low))
		for i := range low {
			parts[i] = low[i].String()
		}

		return horizons{}, nil, errors.NewConfigurationError(
			"[utxoset] %s is too low for the reorg depth the node accepts: %s. Set %s=true to start anyway, accepting that such a reorg cannot be undone",
			cfg.name(), strings.Join(parts, "; "), allowLowRetentionSetting)
	}

	for _, b := range low {
		warnings = append(warnings, fmt.Sprintf("%s=true: %s", allowLowRetentionSetting, b))
	}

	return h, warnings, nil
}

// widthsTableSQL records the database's partition widths, once, when the schema is first created.
const widthsTableSQL = `
CREATE TABLE IF NOT EXISTS utxoset_widths (
    id             SMALLINT PRIMARY KEY CHECK (id = 0),
    tx_body_width        INTEGER  NOT NULL CHECK (tx_body_width > 0),
    spend_journal_width  INTEGER  NOT NULL CHECK (spend_journal_width > 0),
    tx_mined_width       INTEGER  NOT NULL CHECK (tx_mined_width > 0)
)`

const readWidthsSQL = `SELECT tx_body_width, spend_journal_width, tx_mined_width FROM utxoset_widths WHERE id = 0`

// writeWidthsSQL writes the width record unless another opener wrote it first.
const writeWidthsSQL = `INSERT INTO utxoset_widths (id, tx_body_width, spend_journal_width, tx_mined_width) VALUES (0, $1, $2, $3) ON CONFLICT (id) DO NOTHING`

// widthsPresentSQL says whether the database has a width record table and whether it has the schema.
const widthsPresentSQL = `SELECT to_regclass('utxoset_widths') IS NOT NULL, to_regclass('tx_mined_floor') IS NOT NULL`

// databaseWidths reads the widths this database records, writing nothing. A database with no record
// answers the widths it would record: ReferenceWidths if it already has the schema, because every
// database created before the record was built at those, and fresh otherwise.
func databaseWidths(ctx context.Context, pool *pgxpool.Pool, fresh PartitionWidths) (PartitionWidths, error) {
	var hasRecord, hasSchema bool

	if err := pool.QueryRow(ctx,
		widthsPresentSQL).Scan(&hasRecord, &hasSchema); err != nil {
		return PartitionWidths{}, errors.NewStorageError("[utxoset] look for the partition width record", err)
	}

	if hasRecord {
		w, found, err := readWidths(ctx, pool)
		if err != nil || found {
			return w, err
		}
	}

	if hasSchema {
		return ReferenceWidths, nil
	}

	return fresh, nil
}

// widthsLockKey is the advisory lock that serialises openers creating and writing the width record.
const widthsLockKey = int64(0x7574786f77696474) // "utxowidt"

// widthsLockTimeout bounds how long an opener waits for another opener's width record transaction.
const widthsLockTimeout = 30 * time.Second

// recordWidths writes w as the database's widths unless it already records some, and returns what it
// records. Several services open one database at once: the advisory lock makes them create the table
// and write the row one at a time, so the first writer wins and every opener reads back the winner.
func recordWidths(ctx context.Context, pool *pgxpool.Pool, w PartitionWidths) (PartitionWidths, error) {
	dbTx, err := pool.Begin(ctx)
	if err != nil {
		return PartitionWidths{}, errors.NewStorageError("[utxoset] begin the partition width record", err)
	}

	defer func() { _ = dbTx.Rollback(ctx) }()

	if _, err := dbTx.Exec(ctx, fmt.Sprintf(`SET LOCAL lock_timeout = '%dms'`, widthsLockTimeout.Milliseconds())); err != nil {
		return PartitionWidths{}, errors.NewStorageError("[utxoset] bound the partition width record's lock wait", err)
	}

	if _, err := dbTx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, widthsLockKey); err != nil {
		return PartitionWidths{}, errors.NewStorageError("[utxoset] wait %s for another opener's partition width record", widthsLockTimeout, err)
	}

	if _, err := dbTx.Exec(ctx, widthsTableSQL); err != nil {
		return PartitionWidths{}, errors.NewStorageError("[utxoset] create the partition width record", err)
	}

	if _, err := dbTx.Exec(ctx,
		writeWidthsSQL,
		int32(w.TxBody), int32(w.SpendJournal), int32(w.TxMined)); err != nil { //nolint:gosec // widths are at most MaxRetentionBlocks
		return PartitionWidths{}, errors.NewStorageError("[utxoset] write the partition width record", err)
	}

	got, found, err := readWidths(ctx, dbTx)
	if err != nil {
		return PartitionWidths{}, err
	}

	if !found {
		return PartitionWidths{}, errors.NewStorageError("[utxoset] the partition width record is missing after it was written")
	}

	if err := dbTx.Commit(ctx); err != nil {
		return PartitionWidths{}, errors.NewStorageError("[utxoset] commit the partition width record", err)
	}

	return got, nil
}

func readWidths(ctx context.Context, q rowQuerier) (PartitionWidths, bool, error) {
	var body, journal, mined int32

	err := q.QueryRow(ctx, readWidthsSQL).Scan(&body, &journal, &mined)
	if errors.Is(err, pgx.ErrNoRows) {
		return PartitionWidths{}, false, nil
	}

	if err != nil {
		return PartitionWidths{}, false, errors.NewStorageError("[utxoset] read the partition width record", err)
	}

	return PartitionWidths{TxBody: uint32(body), SpendJournal: uint32(journal), TxMined: uint32(mined)}, true, nil //nolint:gosec // the record's CHECKs keep them positive
}
