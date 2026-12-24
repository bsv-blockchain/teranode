// Package options provides configuration structures and functions for blob store operations.
// It defines a flexible set of options that can be applied at both the store level (global
// configuration) and at the individual file operation level (per-operation configuration).
// The package supports various blob storage features including custom filenames, extensions,
// Delete-At-Height (DAH) values, directory organization, and metadata handling.
package options

import (
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/stores/blob/storetypes"
	"github.com/bsv-blockchain/teranode/util"
)

// Options represents the complete set of configuration options for blob operations.
// It combines both store-level options (which apply globally) and file-level options
// (which apply to individual operations). The structure is designed to be flexible
// and extensible to accommodate various blob storage configuration needs.
type Options struct {
	// BlockHeightRetention is the default number of blocks to retain blobs (StoreOption)
	// When a blob is stored without an explicit DAH, it will be set to expire after
	// the current block height plus this retention period
	BlockHeightRetention uint32
	// DAH (Delete-At-Height) is the blockchain height at which a blob should be deleted (FileOption)
	// When this height is reached or exceeded, the blob becomes eligible for deletion
	DAH uint32
	// Filename is an optional custom name for storing a blob instead of using its hash
	Filename string
	// SubDirectory is an optional subdirectory for organizing blobs within the store
	SubDirectory string
	// HashPrefix controls how hash-based directory structures are created
	// Positive: Use first N characters of hash as directory
	// Negative: Use last N characters of hash as directory
	// Zero: Don't use hash-based directories
	HashPrefix int
	// AllowOverwrite determines if existing blobs can be overwritten
	AllowOverwrite bool
	// ExclusivePublish makes a no-overwrite write in the file store exclusive (FileOption).
	// Without it the file store refuses a key that exists with a check made before the body
	// is written, and of two writers racing past that check the later publish replaces the
	// earlier one. With it the blob is published by hard-linking the finished temporary file
	// to its name, which fails if the name exists, so exactly one of the two is told it
	// created the blob and the other gets ErrBlobAlreadyExists. Ignored when AllowOverwrite
	// is set, and by every other store.
	ExclusivePublish bool
	// RequireDurable makes a file store write fail unless the file and its directory entry were
	// synced to disk, whatever the store's fsyncMode (FileOption). Ignored by every other store.
	RequireDurable bool
	// ExtendOnly makes SetDAH only move a blob's scheduled deletion later (FileOption). It never
	// schedules one, so a blob with none, such as one made permanent with SetDAH 0, keeps none, and
	// it never moves one earlier.
	ExtendOnly bool
	// SkipHeader determines if the file header should be skipped for easier CLI readability
	SkipHeader bool

	// SingleAttempt makes a delete send its request at most once (FileOption). The S3 store turns its
	// client's retries off for it and the HTTP store carries it to the blob server. The other stores
	// send no request, so they ignore it.
	SingleAttempt bool

	// FormatVersion selects the header magic a write gives the file (fileformat.NewHeaderVersion).
	// Zero is each file type's default magic.
	FormatVersion int
	// PersistSubDir is a subdirectory for persistent storage in tiered storage models
	PersistSubDir string
	// LongtermStoreURL is the URL for a longterm storage backend in tiered storage models
	LongtermStoreURL *url.URL
	// BlockHeightCh is a channel for tracking block heights
	BlockHeightCh chan uint32
	// DisableDAH disables all Delete-At-Height functionality for this store (StoreOption)
	// When true, the store will never create .dah files or participate in DAH-based cleanup
	// This is useful for external stores where lifecycle management is handled by other systems
	DisableDAH bool
	// BlobDeletionScheduler is used to schedule blob deletions via blockchain service (StoreOption)
	BlobDeletionScheduler BlobDeletionScheduler
	// StoreType identifies which blob store this is (StoreOption)
	// Used by blockchain service to identify which store this is in the deletion queue
	StoreType storetypes.BlobStoreType
	// HTTPAuthToken is the shared secret the HTTP blob store presents on mutating
	// requests (StoreOption)
	HTTPAuthToken string
	// HTTPAuthTokenSet records that WithHTTPAuthToken was given, so an explicit empty token
	// is distinguishable from no option at all (StoreOption)
	HTTPAuthTokenSet bool
}

// StoreOption is a function type for configuring store-level options.
// These options apply globally to all operations performed by a store instance.
type StoreOption func(*Options)

// FileOption is a function type for configuring file-level options.
// These options apply only to the specific blob operation being performed.
type FileOption func(*Options)

// NewStoreOptions creates a new Options instance configured with store-level options.
// This function is typically used when creating a new blob store to establish its
// default behavior and configuration.
//
// Parameters:
//   - opts: Variable number of StoreOption functions to apply
//
// Returns:
//   - *Options: A configured Options instance with store-level defaults
func NewStoreOptions(opts ...StoreOption) *Options {
	options := &Options{}

	for _, opt := range opts {
		opt(options)
	}

	return options
}

// NewFileOptions creates a new Options instance configured with file-level options.
// This function is typically used when performing individual blob operations to
// specify operation-specific behavior.
//
// Parameters:
//   - opts: Variable number of FileOption functions to apply
//
// Returns:
//   - *Options: A configured Options instance with file-level settings
func NewFileOptions(opts ...FileOption) *Options {
	options := &Options{}
	for _, opt := range opts {
		opt(options)
	}

	return options
}

// WithDefaultBlockHeightRetention configures the default block height retention for the store.
func WithDefaultBlockHeightRetention(blockHeightRetention uint32) StoreOption {
	return func(s *Options) {
		s.BlockHeightRetention = blockHeightRetention
	}
}

// WithDefaultSubDirectory configures the default subdirectory for the store.
func WithDefaultSubDirectory(subDirectory string) StoreOption {
	return func(s *Options) {
		s.SubDirectory = subDirectory
	}
}

// WithHashPrefix configures the use of hash prefixes in file naming.
// Parameters:
//   - length: The number of characters from the hash to use.
//     Positive: Use prefix from start of hash.
//     Negative: Use suffix from end of hash.
//     Zero: Don't use a hash in the filename.
//
// This option helps in organizing files and avoiding name collisions.
func WithHashPrefix(length int) StoreOption {
	return func(s *Options) {
		s.HashPrefix = length
	}
}

// WithDisableDAH disables all Delete-At-Height functionality for the store.
// When enabled, the store will never create .dah files or participate in DAH-based cleanup.
// This is useful for external stores where lifecycle management is handled by other systems
// (e.g., Aerospike pruner service managing external file cleanup).
func WithDisableDAH(disable bool) StoreOption {
	return func(s *Options) {
		s.DisableDAH = disable
	}
}

// WithBlobDeletionScheduler sets the blob deletion scheduler (typically a blockchain client).
func WithBlobDeletionScheduler(scheduler BlobDeletionScheduler) StoreOption {
	return func(s *Options) {
		s.BlobDeletionScheduler = scheduler
	}
}

// WithStoreType sets the blob store type enum value for pruner scheduling.
// The store type (0=TXSTORE, 1=SUBTREESTORE, etc.) allows the pruner to look up
// the blob store URL from settings, enabling distributed deployments.
func WithStoreType(storeType storetypes.BlobStoreType) StoreOption {
	return func(s *Options) {
		s.StoreType = storeType
	}
}

// WithHTTPAuthToken sets the shared secret the HTTP blob store presents on mutating
// requests. It is an option rather than a URL parameter because store URLs are logged
// verbatim (see services/pruner/blob_deletion_worker.go).
func WithHTTPAuthToken(token string) StoreOption {
	return func(s *Options) {
		s.HTTPAuthToken = token
		s.HTTPAuthTokenSet = true
	}
}

// Per-call options

// WithDeleteAt configures the DAH for the file.
func WithDeleteAt(dah uint32) FileOption {
	return func(s *Options) {
		s.DAH = dah
	}
}

// WithExclusivePublish asks the file store to publish a no-overwrite write exclusively
// (see Options.ExclusivePublish). The legacy sync's subtree writer passes it, because it
// records only the subtree files it created and must never be told it created one another
// writer published. It costs a crash-left temporary name that is a second hard link to the
// blob, and a store on a filesystem without hard links falls back to a plain rename.
func WithExclusivePublish() FileOption {
	return func(s *Options) {
		s.ExclusivePublish = true
	}
}

// WithRequireDurable asks the file store to sync the file and its directory before the write
// returns, and to fail the write if either sync fails (see Options.RequireDurable). The
// external-transaction converter passes it before it deletes the full transaction file.
func WithRequireDurable() FileOption {
	return func(s *Options) {
		s.RequireDurable = true
	}
}

// WithExtendOnly makes a SetDAH only move the blob's scheduled deletion later, and never schedule
// one. See Options.ExtendOnly.
func WithExtendOnly() FileOption {
	return func(s *Options) {
		s.ExtendOnly = true
	}
}

// WithNoDAH turns Delete-At-Height off for one operation, whatever retention the
// store itself was built with. It is the file-level counterpart of the
// WithDisableDAH store option, and the counterpart of WithNoHashPrefix below:
// something a caller can pass to undo a store-level default it does not own.
//
// It exists because MergeOptions copies the store's BlockHeightRetention into
// every operation BEFORE any file option runs, and the file store then derives a
// DAH from that retention for any blob that has none of its own. A caller that
// owns the whole lifetime of the blobs it writes — deleting them itself, on its
// own schedule, and needing them present until it does — otherwise has no way to
// say so, and would silently start losing blobs the day somebody gave its store
// a retention. Pass it on every operation for such a blob, not only the write.
func WithNoDAH() FileOption {
	return func(s *Options) {
		s.DAH = 0
		s.DisableDAH = true
	}
}

// WithSingleAttempt makes a delete send its request at most once. See Options.SingleAttempt.
func WithSingleAttempt() FileOption {
	return func(s *Options) {
		s.SingleAttempt = true
	}
}

// WithFilename configures the filename for the file.
func WithFilename(name string) FileOption {
	return func(s *Options) {
		s.Filename = name
	}
}

// WithSubDirectory configures the subdirectory for the file.
func WithSubDirectory(subDirectory string) FileOption {
	return func(s *Options) {
		s.SubDirectory = subDirectory
	}
}

// WithAllowOverwrite configures whether to allow overwriting of the file.
func WithAllowOverwrite(allowOverwrite bool) FileOption {
	return func(s *Options) {
		s.AllowOverwrite = allowOverwrite
	}
}

// WithFormatVersion makes a write give the file the header of format version for its file type
// (fileformat.NewHeaderVersion). The file, memory and S3 stores refuse the write when the file type
// has no such version. The file store skips the header, and this check, for a write with
// WithSkipHeader; the memory and S3 stores write and check the header either way.
// It sets only the header: the caller writes the body that version describes.
func WithFormatVersion(version int) FileOption {
	return func(s *Options) {
		s.FormatVersion = version
	}
}

// WithSkipHeader configures whether to skip writing the file header for easier CLI readability.
func WithSkipHeader(skipHeader bool) FileOption {
	return func(s *Options) {
		s.SkipHeader = skipHeader
	}
}

func WithNoHashPrefix() FileOption {
	return func(s *Options) {
		s.HashPrefix = 0
	}
}

// WithLongtermStorage configures longterm storage options for the store.
// This enables the three-layer storage functionality (primary local, persistent local, and longterm store, like S3).
// Parameters:
//   - persistSubDir: The subdirectory for persistent storage
//   - longtermStoreURL: The URL for longterm storage (can be nil to disable longterm storage)
//
// The idea here is that an external process will handle persisting all items in the persistSubDir
// to whatever longterm storage is required.  The longtermStoreURL is used to initialize the
// longterm store client that can access that longterm storage for retrieval operations.
func WithLongtermStorage(persistSubDir string, longtermStoreURL *url.URL) StoreOption {
	return func(s *Options) {
		s.PersistSubDir = persistSubDir

		s.LongtermStoreURL = longtermStoreURL
	}
}

// WithBlockHeightCh configures the block height channel for the store.
func WithBlockHeightCh(blockHeightCh chan uint32) StoreOption {
	return func(s *Options) {
		s.BlockHeightCh = blockHeightCh
	}
}

// MergeOptions combines StoreOptions and FileOptions into a single MergedOptions struct
// MergeOptions combines store-level options with file-level options.
// This function is used to create a final configuration that incorporates both
// the store's default settings and any operation-specific overrides. Store-level
// options provide defaults, while file-level options take precedence when specified.
//
// Parameters:
//   - storeOpts: The store-level options to use as defaults
//   - fileOpts: The file-level options to override defaults with
//
// Returns:
//   - *Options: A new Options instance with the combined configuration
func MergeOptions(storeOpts *Options, fileOpts []FileOption) *Options {
	options := &Options{}

	if storeOpts != nil {
		options.BlockHeightRetention = storeOpts.BlockHeightRetention
		options.SubDirectory = storeOpts.SubDirectory
		options.HashPrefix = storeOpts.HashPrefix
		options.SkipHeader = storeOpts.SkipHeader
		options.PersistSubDir = storeOpts.PersistSubDir
		options.LongtermStoreURL = storeOpts.LongtermStoreURL
		options.DisableDAH = storeOpts.DisableDAH
	}

	for _, opt := range fileOpts {
		opt(options)
	}

	return options
}

// AllowOverwriteQueryParam is the query key an HTTP blob client sets on a POST that asks to
// replace an existing blob. Only HTTPBlobServer.handleSet reads it, and only for a caller that
// presented the shared secret; FileOptionsToQuery never emits it and QueryToFileOptions never
// reads it, so no other request can carry or honour it.
const AllowOverwriteQueryParam = "allowOverwrite"

// FileOptionsToQuery converts FileOptions to URL query parameters
// FileOptionsToQuery converts FileOptions to URL query parameters.
// This is useful for transmitting blob options over HTTP or other URL-based protocols.
// The function encodes options into standard URL query parameters that can be decoded
// on the receiving end.
//
// Parameters:
//   - fileType: The file type to use
//   - opts: The file options to convert
//
// Returns:
//   - url.Values: URL query parameters representing the options
func FileOptionsToQuery(fileType fileformat.FileType, opts ...FileOption) url.Values {
	options := NewFileOptions(opts...)
	query := url.Values{}

	query.Set("fileType", fileType.String())

	if options.DAH > 0 {
		// NOTE: The "dah" parameter is included for diagnostics/logging only. The receiving
		// node intentionally does NOT consume this value — each teranode applies its own DAH
		// based on its local BlockHeightRetention setting, since a peer's DAH is not relevant
		// to the receiver's retention policy. See QueryToFileOptions for the receiving side.
		query.Set("dah", strconv.FormatUint(uint64(options.DAH), 10))
	}

	if options.Filename != "" {
		query.Set("filename", options.Filename)
	}

	if options.FormatVersion != fileformat.FormatVersionDefault {
		query.Set(FormatVersionQueryParam, strconv.Itoa(options.FormatVersion))
	}

	if options.SingleAttempt {
		query.Set(SingleAttemptQueryParam, "true")
	}

	return query
}

// SingleAttemptQueryParam carries WithSingleAttempt to an HTTP blob server. A server that predates
// it ignores it and deletes with its store's retries.
const SingleAttemptQueryParam = "singleAttempt"

// FormatVersionQueryParam carries WithFormatVersion to an HTTP blob server, so the file it writes
// has the header of the body it was sent. A server that predates it ignores it and writes the
// default header; whole readers still read that file, and it is never read by position.
const FormatVersionQueryParam = "formatVersion"

// ExtendDAHQueryParam is the query key an HTTP blob client sends, in place of "dah", for an
// extend-only SetDAH. A blob server that predates extend-only knows only "dah" and answers 400 to
// a PATCH without it, so it refuses an extension it cannot honour instead of scheduling a deletion.
const ExtendDAHQueryParam = "extendDah"

// QueryToFileOptions converts URL query parameters to FileOptions.
// Used on the receiving end of an HTTP request to reconstruct file options from query parameters.
//
// NOTE: This intentionally does NOT read the "dah" query parameter sent by FileOptionsToQuery.
// Each teranode has its own GlobalBlockHeightRetention setting, so when fetching a blob from
// a peer, the receiver applies its own DAH policy — not the sender's. The receiving node's
// file store applies DAH automatically via constructFilename() using its local
// BlockHeightRetention setting (see file.go constructFilename: dah = currentBlockHeight +
// BlockHeightRetention).
//
// The "blockHeightRetention" query key, despite its name, maps to WithDeleteAt() and is
// treated as an absolute DAH value (not a relative retention window). It is not sent in
// normal peer-to-peer blob transfers; it exists for explicit override scenarios only.
//
// Overwrite is deliberately NOT reconstructed here: this runs for every method, before the
// caller is known. HTTPBlobServer.handleSet reads AllowOverwriteQueryParam itself and honours
// it only for a caller that passed the bearer-token check. The "filename" key is honoured
// only after ValidateFilename accepts it.
//
// Parameters:
//   - query: URL query parameters to convert
//
// Returns:
//   - []FileOption: File options reconstructed from the query parameters
//   - error: An invalid-argument error if the query carries a filename that is not a
//     single portable basename (see ValidateFilename). The query comes from an
//     unauthenticated HTTP client, so the filename is validated here, before any backend
//     sees it, rather than trusting each backend to do so.
func QueryToFileOptions(query url.Values) ([]FileOption, error) {
	var opts []FileOption

	if blockHeightRetentionStr := query.Get("blockHeightRetention"); blockHeightRetentionStr != "" {
		if blockHeightRetention, err := strconv.ParseUint(blockHeightRetentionStr, 10, 32); err == nil {
			opts = append(opts, WithDeleteAt(uint32(blockHeightRetention)))
		}
	}

	if filename := query.Get("filename"); filename != "" {
		if err := ValidateFilename(filename); err != nil {
			return nil, err
		}

		opts = append(opts, WithFilename(filename))
	}

	if version := query.Get(FormatVersionQueryParam); version != "" {
		if version != strconv.Itoa(fileformat.FormatVersion2) {
			return nil, errors.NewInvalidArgumentError("%s %q is not a format version this server writes", FormatVersionQueryParam, version)
		}

		opts = append(opts, WithFormatVersion(fileformat.FormatVersion2))
	}

	if query.Get(SingleAttemptQueryParam) == "true" {
		opts = append(opts, WithSingleAttempt())
	}

	return opts, nil
}

// MaxFilenameLength bounds the length of a caller-supplied blob filename. 255 bytes is the
// per-component limit on every mainstream filesystem and comfortably above any name Teranode
// generates (a hex-encoded hash plus extension is under 80 bytes).
const MaxFilenameLength = 255

// ValidateFilename checks that name is a single portable basename that can be used verbatim
// as a path component (file backend) or object-key component (S3 backend) without escaping
// the store's configured base directory or key prefix.
//
// The name is rejected when it is empty, longer than MaxFilenameLength, equal to "." or "..",
// or contains any of: a slash, a backslash, a NUL byte, a colon (Windows volume prefix such
// as "C:"), or a percent-encoded slash, backslash or dot (a double-encoded separator that a
// downstream decoder could turn back into a real one). The check is deliberately a fixed
// deny-list on the raw string: it does not clean or normalise the input, so there is no
// ambiguity between what was validated and what is used.
//
// The guarantee covers the name used whole. An accepted name may still start or end with "..",
// so a caller that cuts further path components out of it must check those itself, as
// ConstructFilename does for its hash-prefix folder.
func ValidateFilename(name string) error {
	if name == "" {
		return errors.NewInvalidArgumentError("filename must not be empty")
	}

	if len(name) > MaxFilenameLength {
		return errors.NewInvalidArgumentError("filename exceeds %d bytes", MaxFilenameLength)
	}

	if name == "." || name == ".." {
		return errors.NewInvalidArgumentError("filename must not be a relative directory reference")
	}

	if strings.ContainsAny(name, "/\\\x00:") {
		return errors.NewInvalidArgumentError("filename contains invalid path characters")
	}

	lower := strings.ToLower(name)
	for _, enc := range []string{"%2f", "%5c", "%2e", "%00"} {
		if strings.Contains(lower, enc) {
			return errors.NewInvalidArgumentError("filename contains percent-encoded path characters")
		}
	}

	return nil
}

// validatePathWithinBase ensures the resolved path stays within basePath to prevent
// path traversal attacks. It resolves both paths to absolute form and checks that
// the target path is a subdirectory of the base path.
func validatePathWithinBase(basePath, targetPath string) error {
	absBase, err := absolutePath(basePath)
	if err != nil {
		return err
	}
	absTarget, err := absolutePath(targetPath)
	if err != nil {
		return err
	}

	// Ensure target is within base (with proper separator handling)
	// The target must either equal the base or start with base + separator
	if absTarget != absBase && !strings.HasPrefix(absTarget, absBase+string(os.PathSeparator)) {
		return errors.NewInvalidArgumentError("path escapes base directory")
	}

	return nil
}

// absolutePath cleans a path that is already absolute, removing any . or .. components, and
// resolves a relative one against the working directory. filepath.Abs behaves the same way on
// unix, but only as an implementation detail; spelling the split out here makes the guarantee
// local. The file store hands ConstructFilename an absolute base and joins every target onto
// it, so on the read and write path neither call reaches os.Getwd, which stats "." and $PWD
// each time. Only a relative base, such as the null store's empty one, still pays for that.
func absolutePath(path string) (string, error) {
	if filepath.IsAbs(path) {
		return filepath.Clean(path), nil
	}

	return filepath.Abs(path)
}

func (o *Options) ConstructFilename(basePath string, key []byte, fileType fileformat.FileType) (string, error) {
	var (
		filename string
		prefix   string
	)

	// Validate SubDirectory doesn't contain path traversal sequences
	if strings.Contains(o.SubDirectory, "..") {
		return "", errors.NewInvalidArgumentError("subdirectory contains path traversal sequence")
	}

	if len(o.Filename) > 0 {
		// Same rule as the S3 backend and the HTTP query parser: a single portable basename.
		if err := ValidateFilename(o.Filename); err != nil {
			return "", err
		}

		filename = o.Filename
	} else {
		filename = util.ReverseAndHexEncodeSlice(key)
	}

	// For negative HashPrefix, take characters from the end
	// For positive HashPrefix, take characters from the beginning
	prefix = o.CalculatePrefix(filename)

	// A caller-supplied filename that starts or ends with ".." passes ValidateFilename, but with
	// a HashPrefix of 2 or -2 it yields the prefix "..", and filepath.Join would resolve that
	// folder one level above SubDirectory.
	if prefix == ".." {
		return "", errors.NewInvalidArgumentError("filename yields a parent-directory hash prefix")
	}

	// Build the folder to use based on the StoreOption SubDirectory and the calculated prefix
	folder := filepath.Join(basePath, o.SubDirectory, prefix)

	// Validate the folder path stays within basePath
	if err := validatePathWithinBase(basePath, folder); err != nil {
		return "", err
	}

	// Create the folder if it doesn't exist but only if we have a prefix as the subdirectory
	// would already have been created by StoreOptions
	if prefix != "" {
		if err := os.MkdirAll(folder, 0755); err != nil {
			return "", errors.NewProcessingError("failed to create directory %s", folder, err)
		}
	}

	finalPath := filepath.Join(folder, filename) + "." + fileType.String()

	// Final validation that the complete path stays within basePath
	if err := validatePathWithinBase(basePath, finalPath); err != nil {
		return "", err
	}

	return finalPath, nil
}

func (o *Options) CalculatePrefix(filename string) string {
	var prefix string

	if o.HashPrefix != 0 {
		if o.HashPrefix < 0 {
			start := len(filename) + o.HashPrefix // in this case, the hash prefix is negative, so we start from the end of the filename
			if start < 0 {
				start = 0
			}

			prefix = filename[start:]
		} else {
			end := o.HashPrefix
			if end > len(filename) {
				end = len(filename)
			}

			prefix = filename[:end]
		}
	}

	return prefix
}
