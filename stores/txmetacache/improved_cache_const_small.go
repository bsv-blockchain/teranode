//go:build smalltxmetacache

// Package txmetacache provides small-scale cache configuration for development environments.
// Uses build tags to select appropriate cache size for development and testing.
package txmetacache

import "github.com/bsv-blockchain/teranode/ulogger"

// BucketsCount defines the number of cache buckets (32 for development environments).
const BucketsCount = 32

// MapInitialCapacity is the expected total number of entries across the entire cache (small dev env).
// Used as capacity hint when creating SplitSwissLockFreeMapUint64 index maps.
const MapInitialCapacity = 10_000

// ChunkSize defines the memory chunk size (maxValueSizeKB * 512 = ~1MB per chunk).
const ChunkSize = maxValueSizeKB * 512

// LogCacheConfig logs which cache configuration is active and its bucket/capacity constants,
// to the caller's logger, so a caller that silences its logger silences this line too.
func LogCacheConfig(logger ulogger.Logger, bucketsCount, mapInitialCapacity int) {
	logger.Debugf("Using improved_cache_const_small.go")
	logger.Infof("txmetacache: BucketsCount=%d MapInitialCapacity=%d", bucketsCount, mapInitialCapacity)
}
