// Package options provides configuration options for blockchain store operations.
// It implements the functional options pattern for customizing block storage behavior.
//
// This package follows the functional options pattern, which allows for flexible and
// extensible configuration of blockchain storage operations without breaking API
// compatibility when new options are added. Options are implemented as functions that
// modify a configuration struct, allowing for a clean and expressive API.
//
// The primary use case is configuring block storage operations with flags that control
// how blocks are processed, such as whether mining status or subtree data should be
// explicitly set. This pattern allows for optional parameters without requiring
// numerous method overloads or complex parameter structs.
package options

// StoreBlockOptions defines the configuration parameters for storing blocks.
// It controls metadata flags that affect how blocks are processed and stored.
type StoreBlockOptions struct {
	// MinedSet indicates whether the mined status flag is explicitly set for the block
	MinedSet bool
	// SubtreesSet indicates whether the subtrees data is explicitly set for the block
	SubtreesSet bool
	// PersistedAt indicates whether to set the persisted_at timestamp for the block
	PersistedAt bool
	// Invalid indicates whether the block is marked as invalid
	Invalid bool
	// ID is an optional identifier for the block, instead of incrementing the last known block ID
	ID uint64
	// TxsWithoutRecord is the number of the block's transactions stored without a UTXO record, as
	// quick validation's catch-up stores one it skipped as unspendable. Nil leaves it unknown.
	TxsWithoutRecord *uint64
}

// StoreBlockOption is a function type that modifies StoreBlockOptions.
// It implements the functional options pattern for configuring block storage.
type StoreBlockOption func(*StoreBlockOptions)

// ProcessStoreBlockOptions creates a StoreBlockOptions instance with default values and applies the provided options.
func ProcessStoreBlockOptions(opts ...StoreBlockOption) *StoreBlockOptions {
	options := &StoreBlockOptions{
		MinedSet:    false,
		SubtreesSet: false,
		Invalid:     false,
	}

	for _, o := range opts {
		if o != nil {
			o(options)
		}
	}

	return options
}

// WithMinedSet creates an option that sets the MinedSet flag.
// This option controls whether a block's mined status is explicitly recorded.
//
// Parameters:
//   - b: Boolean value to set for MinedSet flag
//
// Returns:
//   - StoreBlockOption: Function that applies the configuration
func WithMinedSet(b bool) StoreBlockOption {
	return func(opts *StoreBlockOptions) {
		opts.MinedSet = b
	}
}

// WithSubtreesSet creates an option that sets the SubtreesSet flag.
// This option controls whether a block's subtree data is explicitly recorded.
//
// Parameters:
//   - b: Boolean value to set for SubtreesSet flag
//
// Returns:
//   - StoreBlockOption: Function that applies the configuration
func WithSubtreesSet(b bool) StoreBlockOption {
	return func(opts *StoreBlockOptions) {
		opts.SubtreesSet = b
	}
}

// WithPersistedAt creates an option that sets the PersistedAt timestamp.
// This option specifies when the block was persisted.
//
// Parameters:
//   - d: Time value to set for PersistedAt field
//
// Returns:
//   - StoreBlockOption: Function that applies the configuration
func WithPersistedAt() StoreBlockOption {
	return func(opts *StoreBlockOptions) {
		opts.PersistedAt = true
	}
}

// WithInvalid creates an option that sets the Invalid flag.
// This option marks a block as invalid when creating it.
//
// Parameters:
//   - b: Boolean value to set for Invalid flag
//
// Returns:
//   - StoreBlockOption: Function that applies the configuration
func WithInvalid(b bool) StoreBlockOption {
	return func(opts *StoreBlockOptions) {
		opts.Invalid = b
	}
}

// WithTxsWithoutRecord records n as the number of the block's transactions stored without a UTXO
// record. The lanes mined step leaves them out of the member count it expects. A block stored
// without this option holds an unknown count, which is not zero: strict lanes refuse to mark it
// mined (BlockHeaderMeta.TxsWithoutRecord).
func WithTxsWithoutRecord(n uint64) StoreBlockOption {
	return func(opts *StoreBlockOptions) {
		opts.TxsWithoutRecord = &n
	}
}

// WithID creates an option that sets the ID field.
// This option specifies the unique identifier for a block. If the block's hash
// is already stored, the id is not checked and StoreBlock returns ErrBlockExists.
// Otherwise, for any block other than genesis, the id must not be one another
// stored block has, and must be the id AssignBlockID reserved for the hash or,
// once that reservation is gone (a rewind, an id-order drop, or an older build's age
// sweep), an id the sequence has issued that no
// other hash has reserved. Any other id is refused with a StorageError (see
// blockchain.Store.StoreBlock).
//
// Parameters:
//   - id: Integer value to set for ID field
//
// Returns:
//   - StoreBlockOption: Function that applies the configuration
func WithID(id uint64) StoreBlockOption {
	return func(opts *StoreBlockOptions) {
		opts.ID = id
	}
}
