package sql

import (
	"context"
	"database/sql"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/tracing"
)

// StoreSeedHeaders stores a run of blocks that extend one another, starting on the best block, in
// one transaction, for the seeder's header pass. Each block gets the row StoreBlock writes for a
// block that extends the best block, through the same INSERT (storeBlockOnParent): BIP34 coinbase
// height, chain work and median time past are worked out for every block, and the parent's facts
// are carried over from the block before, so a block costs one round trip.
//
// It first drops the leading blocks that are already stored, as a run stopped part way leaves them;
// StoreBlock answers each of those with ErrBlockExists, which the seeder ignores. It reports true
// when the rest is stored, or nothing is left. It writes nothing and reports false, without an
// error, when the rest cannot be stored this way and the caller must use StoreBlock: it is not one
// chain that starts on the best block, or one of its hashes holds an id reservation, which StoreBlock
// refuses (refuseUnfinishedQuickValidation). The ID and Invalid
// options make no sense for a run and are refused with an error.
//
// A run whose transaction fails leaves nothing of it stored; a commit whose reply is lost may have
// stored it, and a run again skips what is stored. The caller's time limit does not cut short the wait
// for slowPathMu, which StoreBlock and StoreSeedHeaders take with Lock.
//
// Every read of the pool is made before the transaction begins: on SQLite's shared cache a pool read
// while this goroutine's transaction holds the write lock waits for ever. So the parent is read and the
// median-time cache is warmed with the parent's ancestors first, and the cache is cleared and filled again from those ancestors at the
// start of each attempt, as an earlier attempt's entries describe rows that were rolled back.
func (s *SQL) StoreSeedHeaders(ctx context.Context, blocks []*model.Block, peerID string, opts ...options.StoreBlockOption) (bool, error) {
	storeBlockOptions := options.StoreBlockOptions{}
	for _, opt := range opts {
		opt(&storeBlockOptions)
	}

	if storeBlockOptions.ID != 0 || storeBlockOptions.Invalid {
		return false, errors.NewInvalidArgumentError("StoreSeedHeaders takes no block ID and no invalid option: a run of headers is stored valid, under the IDs the table hands out")
	}

	ctx, _, deferFn := tracing.Tracer("sql").Start(ctx, "sql:StoreSeedHeaders")
	defer deferFn()

	// As storeBlockAttempt: no other write to the chain runs while this call reads the best block,
	// writes the run and moves the caches.
	s.slowPathMu.Lock()
	defer s.slowPathMu.Unlock()

	run, err := s.dropStoredPrefix(ctx, blocks)
	if err != nil {
		return false, err
	}

	if len(run) == 0 {
		return true, nil
	}

	hashes := make([]chainhash.Hash, len(run))
	for i, block := range run {
		hashes[i] = *block.Hash()
	}

	usable, err := s.canStoreAsRun(ctx, run, hashes)
	if err != nil || !usable {
		return false, err
	}

	parentID, parentWork, parentHeight, parentInvalid, err := s.getPreviousBlockInfo(ctx, *run[0].Header.HashPrevBlock)
	if err != nil {
		return false, err
	}

	if parentInvalid {
		return false, nil
	}

	// Every block's median time is read from the cache from here on, so it must hold the ancestors
	// of the first block: up to the median span, fewer near genesis, where no median is taken.
	warm, err := s.fetchBlockTimestampRows(ctx, parentID, min(settings.MedianTimeSpan, int(parentHeight)+1))
	if err != nil {
		return false, err
	}

	// A forked-set node holds the guard for the whole of every StoreBlock attempt (storeBlockAttempt).
	if s.useInMemoryChainCheck {
		s.mainChainRebuilding.Add(1)
		defer s.mainChainRebuilding.Add(-1)
	}

	var (
		lastID  uint64
		failing *model.Block
	)

	err = s.db.RetryTx(ctx, nil, func(tx *sql.Tx) error {
		// RetryTx runs this again after a failed attempt, and a rolled-back id can be handed out
		// again on SQLite, where Add keeps an entry it already has: start from the parent's ancestors.
		s.blockTimestampCache.Clear()

		for _, r := range warm {
			s.blockTimestampCache.Add(r.id, r.parentID, r.blockTime)
		}

		failing = nil
		parent := storeBlockParent{id: parentID, chainWork: parentWork, height: parentHeight + 1}

		for _, block := range run {
			failing = block

			// The driver's error comes back unwrapped, for RetryTx to classify; it is typed below.
			id, height, chainWork, invalid, parentOfBlock, storeErr := s.storeBlockOnParent(ctx, tx, block, peerID, storeBlockOptions, true, parent, true)
			if storeErr != nil {
				return storeErr
			}

			if invalid {
				return errors.NewProcessingError("[StoreSeedHeaders][%s] the block was written invalid, so the run is not stored", block.Hash().String())
			}

			s.blockTimestampCache.Add(id, parentOfBlock, block.Header.Timestamp)

			parent = storeBlockParent{id: id, chainWork: chainWork, height: height + 1}
			lastID = id
		}

		failing = nil

		return nil
	})
	if err != nil {
		s.blockTimestampCache.Clear()

		if failing == nil {
			failing = run[0]
		}

		return false, s.typedStoreBlockError(err, failing)
	}

	// What StoreBlock does after an extend, once for the run.
	s.ResetResponseCache()

	if s.storedHook != nil {
		s.storedHook()
	}

	for i := range hashes {
		s.blockIDReservations.Delete(hashes[i])
	}

	s.updateMaxBlockID(lastID)

	cacheOp := s.responseCache.NewOp(chainhash.HashH([]byte("getBestBlockID")))
	cacheOp.Set(bestBlockIDResult{id: uint32(lastID), hash: &hashes[len(hashes)-1]}, s.cacheTTL) //nolint:gosec // block IDs fit in 32 bits

	return true, nil
}

// dropStoredPrefix returns blocks without its leading run of blocks that are already stored.
func (s *SQL) dropStoredPrefix(ctx context.Context, blocks []*model.Block) ([]*model.Block, error) {
	for i, block := range blocks {
		_, stored, err := s.blockIDByHash(ctx, block.Hash())
		if err != nil {
			return nil, err
		}

		if !stored {
			return blocks[i:], nil
		}
	}

	return nil, nil
}

// canStoreAsRun reports whether run, with the hashes of its blocks, is one chain that starts on the
// best block and can be stored as a run: none of its hashes has an id reservation, which StoreBlock refuses for a block stored without an id. It makes one read
// for all the hashes.
func (s *SQL) canStoreAsRun(ctx context.Context, run []*model.Block, hashes []chainhash.Hash) (bool, error) {
	_, best, err := s.getBestBlockID(ctx)
	if err != nil {
		return false, err
	}

	prev := *best

	for i, block := range run {
		if block.Header.HashPrevBlock == nil || *block.Header.HashPrevBlock != prev {
			return false, nil
		}

		prev = hashes[i]
	}

	reserved, err := s.anyReserved(ctx, hashes)
	if err != nil {
		return false, err
	}

	return !reserved, nil
}

// anyReserved reports whether any of the hashes has an id reservation, in memory or in
// block_id_reservations. The table is empty in normal running.
func (s *SQL) anyReserved(ctx context.Context, hashes []chainhash.Hash) (bool, error) {
	for i := range hashes {
		if s.blockIDReservations.Get(hashes[i]) != nil {
			return true, nil
		}
	}

	if s.engine == util.Postgres {
		raw := make([][]byte, len(hashes))
		for i := range hashes {
			raw[i] = hashes[i][:]
		}

		// QueryContext, not QueryRowContext: the pool's retries and circuit breaker cover it.
		res, err := s.db.QueryContext(ctx, `SELECT EXISTS (SELECT 1 FROM block_id_reservations WHERE hash = ANY($1))`, raw)
		if err != nil {
			return false, errors.NewStorageError("failed to look up the durable block-id reservations of a run of blocks", err)
		}

		defer func() { _ = res.Close() }()

		var found bool

		if res.Next() {
			if err = res.Scan(&found); err != nil {
				return false, errors.NewStorageError("failed to scan the durable block-id reservations of a run of blocks", err)
			}
		}

		if err = res.Err(); err != nil {
			return false, errors.NewStorageError("failed to read the durable block-id reservations of a run of blocks", err)
		}

		return found, nil
	}

	// SQLite: the table holds the reservations of this one file, normally none.
	res, err := s.db.QueryContext(ctx, `SELECT hash FROM block_id_reservations`)
	if err != nil {
		return false, errors.NewStorageError("failed to look up the durable block-id reservations of a run of blocks", err)
	}

	defer func() { _ = res.Close() }()

	inRun := make(map[chainhash.Hash]struct{}, len(hashes))
	for _, h := range hashes {
		inRun[h] = struct{}{}
	}

	for res.Next() {
		var raw []byte
		if err = res.Scan(&raw); err != nil {
			return false, errors.NewStorageError("failed to scan a durable block-id reservation", err)
		}

		if hash, hashErr := chainhash.NewHash(raw); hashErr == nil {
			if _, ok := inRun[*hash]; ok {
				return true, nil
			}
		}
	}

	if err = res.Err(); err != nil {
		return false, errors.NewStorageError("failed to read the durable block-id reservations", err)
	}

	return false, nil
}
