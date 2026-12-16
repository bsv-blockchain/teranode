// Package factory provides a factory for creating UTXO store implementations.
// It supports multiple database backends through build tags and connection URLs.
//
// # Supported Backends
//
// The following storage backends are available:
//   - Aerospike (build tag: aerospike): "aerospike://host:port/namespace/set"
//   - PostgreSQL: "postgres://user:pass@host:port/dbname"
//   - SQLite: "sqlite://path/to/file.db"
//   - SQLite Memory: "sqlitememory://"
//   - In-Memory (build tag: memory): "memory://" (for testing)
//
// # Usage
//
//	import (
//	    "github.com/bitcoin-sv/ubsv/stores/utxo/factory"
//	    "github.com/bitcoin-sv/ubsv/settings"
//	)
//
//	// Initialize from settings
//	store, err := factory.NewStore(ctx, logger, settings, "service-name")
//	if err != nil {
//	    log.Fatal(err)
//	}
//
//	// Use the store
//	metadata, _, err := store.SpendAndCreate(ctx, tx, blockHeight, utxo.WithCreateOnly())
//
// # Features
//
// The factory provides:
//   - Automatic database connection management
//   - Optional logging via URL query parameter "logging=true"
//   - Automatic block height updates via blockchain subscription
//   - Graceful shutdown handling
//
// # Configuration
//
// Store configuration is handled through the settings package and connection URLs.
// The URL format depends on the chosen backend. Connection parameters can be
// specified as URL query parameters.
//
// Example URLs:
//   postgres://user:pass@localhost:5432/utxo?sslmode=disable&logging=true
//   aerospike://localhost:3000/test/utxos?logging=true
//
// # Block Height Management
//
// By default, the factory sets up a blockchain subscription to automatically
// update the store's block height and median time. This can be disabled by
// passing false as the startBlockchainListener parameter to NewStore.
//
// # Logging
//
// Logging can be enabled by adding logging=true to the connection URL:
//
// When enabled, all store operations will be logged with:
//   - Operation name
//   - Parameters
//   - Duration
//   - Error status

package factory

import (
	"context"
	"net/url"
	"strconv"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	storelogger "github.com/bsv-blockchain/teranode/stores/utxo/logger"
	"github.com/bsv-blockchain/teranode/ulogger"
)

const errGettingBestHeightAndTime = "[UTXOStore] error getting best height and time for %s: %v"

var availableDatabases = map[string]func(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, url *url.URL) (utxo.Store, error){}

// An enabled store must not behave like an off store before its owner installs
// the allocator. This source fails instead of allocating or supplying a default.
type unconfiguredLaneSource struct{}

func (s unconfiguredLaneSource) Next(context.Context) (uint64, error) { return 0, s.Ready() }
func (s unconfiguredLaneSource) Start(context.Context) error          { return s.Ready() }
func (unconfiguredLaneSource) Ready() error {
	return errors.NewConfigurationError("lane positions enabled but no lane position source is configured; install a source before creating records, or run historical imports with utxostore_laneMigration=off")
}

// NewStore creates a new UTXO store implementation based on the settings.
// The source parameter is used for logging purposes.
// The startBlockchainListener parameter controls whether to set up automatic
// block height updates (defaults to true if not specified).
func NewStore(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, source string, startBlockchainListener ...bool) (utxo.Store, error) {
	if err := settings.CheckLaneMigration(tSettings.UtxoStore.LaneMigration); err != nil {
		return nil, err
	}

	if err := tSettings.UtxoStore.CheckNettedListWrite(); err != nil {
		return nil, err
	}

	var port int

	var err error

	storeURL := tSettings.UtxoStore.UtxoStore

	if storeURL.Port() != "" {
		port, err = strconv.Atoi(storeURL.Port())
		if err != nil {
			return nil, err
		}
	}

	// lanes runs on Aerospike and utxoset only, the stores this build's lanes checks are built and
	// tested on, so any other store is refused before it opens.
	if tSettings.UtxoStore.LaneMigration.StopsMinedWrites() && storeURL.Scheme != "aerospike" && storeURL.Scheme != "utxoset" {
		return nil, errors.NewConfigurationError("utxostore_laneMigration=lanes runs on the Aerospike and utxoset UTXO stores only, not %q", storeURL.Scheme)
	}

	// The pruner's creating sweep takes a creating record as one of a block's transactions only from its
	// block IDs or its longest-chain mark, and lanes writes no block ID above the checkpoint.
	if tSettings.UtxoStore.LaneMigration.StopsMinedWrites() && tSettings.UtxoStore.UseCreateFirstOrder {
		return nil, errors.NewConfigurationError("utxostore_laneMigration=lanes cannot run with utxostore_useCreateFirstOrder on: the pruner's creating sweep cannot yet see the block of a transaction mined at lanes")
	}

	dbInit, ok := availableDatabases[storeURL.Scheme]
	if ok {
		var utxoStore utxo.Store

		var blockchainClient blockchain.ClientI

		var blockchainSubscriptionCh chan *blockchain.Notification

		// TODO retry on connection failure

		logger.Infof("[UTXOStore] connecting to %s service at %s:%d", storeURL.Scheme, storeURL.Hostname(), port)

		utxoStore, err = dbInit(ctx, logger, tSettings, storeURL)
		if err != nil {
			return nil, err
		}

		if tSettings.UtxoStore.LaneMigration.Stamps() {
			taker, ok := utxo.As[utxo.LanePositionTaker](utxoStore)
			if !ok {
				if closeErr := utxoStore.Close(ctx); closeErr != nil {
					logger.Errorf("[UTXOStore] closing unsupported lane store: %v", closeErr)
				}
				return nil, errors.NewConfigurationError("utxostore_laneMigration=%s requires a UTXO store that can write lane positions", tSettings.UtxoStore.LaneMigration)
			}
			taker.SetLanePositionSource(unconfiguredLaneSource{})
		}

		if tSettings.UtxoStore.UseCreateFirstOrder && !utxoStore.SupportsCreateFirst() {
			logger.Warnf("[UTXOStore] utxostore_useCreateFirstOrder is enabled but the %s store does not support create-first ordering, the setting is ignored and spend-first ordering is used", storeURL.Scheme)
		}

		if storeURL.Query().Get("logging") == "true" {
			utxoStore = storelogger.New(ctx, logger, utxoStore)
		}

		startBlockchain := true
		if len(startBlockchainListener) > 0 {
			startBlockchain = startBlockchainListener[0]
		}

		if startBlockchain {
			// get the latest block height to compare against lock time utxos
			blockchainClient, err = blockchain.NewClient(ctx, logger, tSettings, "stores/utxo/factory")
			if err != nil {
				return nil, errors.NewServiceError("error creating blockchain client", err)
			}

			blockchainSubscriptionCh, err = blockchainClient.Subscribe(ctx, blockchain.SubscriberUTXOStore)
			if err != nil {
				return nil, errors.NewServiceError("error subscribing to blockchain", err)
			}

			blockHeight, medianBlockTime, err := blockchainClient.GetBestHeightAndTime(ctx)
			if err != nil {
				if errors.Is(err, context.Canceled) {
					logger.Infof(errGettingBestHeightAndTime, source, err)
				} else {
					logger.Warnf(errGettingBestHeightAndTime, source, err)
				}
			} else if blockHeight > 0 {
				logger.Debugf("[UTXOStore] setting block state to height %d, median time %d", blockHeight, medianBlockTime)

				// Both values come from the same chain tip, so publish them as
				// one atomic snapshot (issue 1443): two separate setter calls
				// leave a window where GetBlockState readers pair a new height
				// with a stale median time.
				if err = utxoStore.SetBlockState(blockHeight, medianBlockTime); err != nil {
					logger.Errorf("[UTXOStore] error setting block state for %s: %v", source, err)
				}
			} else {
				logger.Infof("[UTXOStore] skipping block height initialization for %s (height is 0)", source)
			}

			logger.Infof("[UTXOStore] starting block height subscription for: %s", source)

			go func() {
				for {
					select {
					case <-ctx.Done():
						logger.Infof("[UTXOStore] shutting down block height subscription for: %s", source)
						return
					case notification := <-blockchainSubscriptionCh:
						if notification.Type == model.NotificationType_Block {
							blockHeight, medianBlockTime, err = blockchainClient.GetBestHeightAndTime(ctx)
							if err != nil {
								if errors.Is(err, context.Canceled) {
									logger.Infof(errGettingBestHeightAndTime, source, err)
								} else {
									logger.Errorf(errGettingBestHeightAndTime, source, err)
								}
							} else if blockHeight > 0 {
								logger.Debugf("[UTXOStore] updated block height to %d and median time to %d for %s", blockHeight, medianBlockTime, source)

								// One atomic snapshot per tip; see the comment on the
								// initialisation path above (issue 1443).
								if err = utxoStore.SetBlockState(blockHeight, medianBlockTime); err != nil {
									logger.Errorf("[UTXOStore] error setting block state for %s: %v", source, err)
								}
							} else {
								logger.Infof("[UTXOStore] skipping block height update for %s (height is 0)", source)
							}
						}
					}
				}
			}()
		}

		return utxoStore, nil
	}

	return nil, errors.NewProcessingError("utxostore: unknown scheme: %s", storeURL.Scheme)
}
