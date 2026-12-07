// Package blockassemblyutil provides utility functions for block assembly coordination.
package blockassemblyutil

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/retry"
)

// WaitForBlockAssemblyReady waits for the block assembly service to be ready to process
// a block at the given height. This ensures that all necessary data (such as coinbase
// transactions) has been processed before allowing block validation to proceed.
//
// The function implements a retry mechanism with linear backoff, checking if the
// block assembly service is not too far behind the target height. This prevents the
// blockchain state from running too far ahead of block assembly, which would cause
// coinbase maturity checks to fail incorrectly in the UTXO store.
//
// It reads block assembly's height through GetBlockAssemblyProcessedBlock, which a
// block assembly with that call answers without waiting on its subtree-processor main
// loop; against an older one the client falls back to GetBlockAssemblyState and waits
// as before. GetBlockAssemblyState also
// fetches the subtree hashes through that loop, so the check for block N+1 queued
// behind block assembly's move to block N. Block assembly raises the processed height
// only when a move succeeds. Before a reorg or reset removes coinbases it changes the
// generation and lowers the height to the common ancestor if it is above it.
// A check that passed before a reorg starts is not revoked by it.
//
// Parameters:
//   - ctx: Context for cancellation
//   - logger: Logger for recording operations
//   - blockAssemblyClient: Client interface to the block assembly service
//   - blockHeight: The height of the block to be processed
//   - maxBlocksBehind: Maximum number of blocks block assembly can be behind
//
// Returns:
//   - error: nil if block assembly is ready, error if timeout or other failure
func WaitForBlockAssemblyReady(
	ctx context.Context,
	logger ulogger.Logger,
	blockAssemblyClient blockassembly.ClientI,
	blockHeight uint32,
	maxBlocksBehind int,
) error {
	// Skip if block assembly client is not available (e.g., in tests)
	if blockAssemblyClient == nil {
		return nil
	}

	// Validate maxBlocksBehind parameter to prevent uint32 wraparound
	if maxBlocksBehind < 0 {
		return errors.NewInvalidArgumentError("maxBlocksBehind must be non-negative, got %d", maxBlocksBehind)
	}

	// Check that block assembly is not more than maxBlocksBehind blocks behind.
	// We allow block assembly to run slightly behind as a performance optimization, but must ensure
	// it stays within the coinbase maturity window to prevent block assembly state resets.
	// This ensures all coinbase transactions have been properly processed before validation proceeds.
	_, err := retry.Retry(ctx, logger, func() (uint32, error) {
		processed, err := blockAssemblyClient.GetBlockAssemblyProcessedBlock(ctx)
		if err != nil {
			return 0, errors.NewProcessingError("failed to get block assembly height", err)
		}

		// Check for overflow before performing addition to prevent uint32 wraparound
		// This could occur if the height is near math.MaxUint32
		maxAllowedHeight := processed.Height
		if maxBlocksBehind > 0 {
			// Calculate max allowed height with overflow check
			if processed.Height > math.MaxUint32-uint32(maxBlocksBehind) {
				// Would overflow - block assembly is too far behind
				return 0, errors.NewProcessingError("block assembly height %d would overflow when adding maxBlocksBehind %d", processed.Height, maxBlocksBehind)
			}
			maxAllowedHeight = processed.Height + uint32(maxBlocksBehind)
		}

		if maxAllowedHeight < blockHeight {
			return 0, errors.NewProcessingError("block assembly is behind, block height %d, block assembly height %d", blockHeight, processed.Height)
		}

		return processed.Height, nil
	},
		retry.WithRetryCount(100),
		retry.WithBackoffDurationType(20*time.Millisecond),
		retry.WithBackoffMultiplier(4),
		retry.WithMessage(fmt.Sprintf("[WaitForBlockAssemblyReady] block assembly block height %d is behind, waiting", blockHeight)),
	)

	if err != nil {
		// block-assembly is still behind, so we cannot process this block
		return err
	}

	return nil
}
