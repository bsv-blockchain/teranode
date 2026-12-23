// Package aerospike provides an Aerospike-based implementation of the UTXO store interface.
// It offers high performance, distributed storage capabilities with support for large-scale
// UTXO sets and complex operations like freezing, reassignment, and batch processing.
//
// # Architecture
//
// The implementation uses a combination of Aerospike Key-Value store and Lua scripts
// for atomic operations. Transactions are stored with the following structure:
//   - Main Record: Contains transaction metadata and up to utxostore_utxoBatchSize UTXOs (default 128)
//   - Pagination Records: Additional records for transactions with more outputs than utxostore_utxoBatchSize (default 128)
//   - External Storage: Optional blob storage for large transactions
//
// # Features
//
//   - Efficient UTXO lifecycle management (create, spend, unspend)
//   - Support for batched operations with LUA scripting
//   - Automatic cleanup of spent UTXOs through DAH
//   - Alert system integration for freezing/unfreezing UTXOs
//   - Metrics tracking via Prometheus
//   - Support for large transactions through external blob storage
//
// # Usage
//
//	store, err := aerospike.New(ctx, logger, settings, &url.URL{
//	    Scheme: "aerospike",
//	    Host:   "localhost:3000",
//	    Path:   "/test/utxos",
//	    RawQuery: "expiration=3600&set=txmeta",
//	})
//
// # Database Structure
//
// Normal Transaction:
//   - inputs: Transaction input data
//   - outputs: Transaction output data
//   - utxos: List of UTXO hashes
//   - totalUtxos: Total number of UTXOs in the transaction
//   - recordUtxos: Total number of UTXO in this record
//   - spentUtxos: Number of spent UTXOs in this record
//   - blockIDs: Block references
//   - isCoinbase: Coinbase flag
//   - spendingHeight: Coinbase maturity height
//   - frozen: Frozen status
//
// Large Transaction with External Storage:
//   - Same as normal but with external=true
//   - Transaction data stored in blob storage
//   - Multiple records when outputs exceed utxostore_utxoBatchSize
//
// # Thread Safety
//
// The implementation is fully thread-safe and supports concurrent access through:
//   - Atomic operations via Lua scripts
//   - Batched operations for better performance
//   - Lock-free reads with optimistic concurrency
package aerospike

import (
	"bytes"
	"crypto/sha1" //nolint:gosec // identifies a UDF body in log output only
	_ "embed"
	"encoding/base64"
	"encoding/hex"
	"math"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
)

// responseLanePos is the spendMulti and setMined reply key carrying the record's own lane
// position, an Aerospike integer holding the record's lanePos bin bit for bit (lane.ToSigned), or 0
// when the record has no such bin.
const responseLanePos = "lanePos"

// responseIdempotentLanePos is the spendMulti reply key mapping each idempotent index whose item
// carried a lanePos to the spender position its slot holds.
const responseIdempotentLanePos = "idempotentLanePos"

//go:embed teranode.lua
var teranodeLUA []byte

var (
	LuaPackage      = "teranode_v80" // N.B. Do not have any "." in this string
	LuaPackageMined = LuaPackage + "_mined"
)

// spendHeightSize is the width of one output's slot in the spendHeights bin: the block height of
// the output's spend as a little-endian uint32, at offset*4. Zero means none was recorded. See
// setSpendHeight in teranode.lua for why the height lives in its own bin and not in the utxos entry.
const spendHeightSize = 4

// frozenUTXOBytes which is FF...FF, which is equivalent to a coinbase placeholder
var frozenUTXOBytes = subtree.FrozenBytes[:]

// LuaReturnValue represents the status code returned from Lua scripts.
type LuaReturnValue string

func (lr LuaReturnValue) String() string {
	return string(lr)
}

// GetFrozenUTXOBytes exposes frozenUTXOBytes to public for testing
func GetFrozenUTXOBytes() []byte {
	return frozenUTXOBytes
}

// Lua Return Values
const (
	// LuaSuccess indicates successful operation
	LuaSuccess LuaReturnValue = "SUCCESS"

	// LuaOk indicates successful operation
	LuaOk LuaReturnValue = "OK"

	// LuaDAHSet indicates deleteAtHeight was set on the record
	LuaDAHSet LuaReturnValue = "DAHSET"

	// LuaDAHUnset indicates deleteAtHeight was unset on the record
	LuaDAHUnset LuaReturnValue = "DAHUNSET"

	// LuaSpent indicates UTXO is already spent
	LuaSpent LuaReturnValue = "SPENT"

	// LuaAllSpent indicates all UTXOs in transaction are spent
	LuaAllSpent LuaReturnValue = "ALLSPENT"

	// LuaNotAllSpent indicates some UTXOs remain unspent
	LuaNotAllSpent LuaReturnValue = "NOTALLSPENT"

	// LuaFrozen indicates UTXO is frozen
	LuaFrozen LuaReturnValue = "FROZEN"

	// LuaTxNotFound indicates transaction doesn't exist
	LuaTxNotFound LuaReturnValue = "TX not found"

	// LuaConflicting indicates conflicting transaction
	LuaConflicting LuaReturnValue = "CONFLICTING"

	// LuaLocked indicates transaction is locked
	LuaLocked LuaReturnValue = "LOCKED"

	// LuaError indicates operation failed
	LuaError LuaReturnValue = "ERROR"

	// LuaCoinbaseImmature indicates coinbase is not spendable yet
	LuaCoinbaseImmature LuaReturnValue = "COINBASE_IMMATURE"

	// LuaPreserve indicates external files need preservation
	LuaPreserve LuaReturnValue = "PRESERVE"
)

const (
	// udfPropagationTimeout is the polling deadline for a registered UDF body to reach every node.
	// A round of node reads already in progress when it passes can overrun it.
	udfPropagationTimeout = 10 * time.Second
	udfPropagationPoll    = 100 * time.Millisecond
)

// registeredUDFContent returns the body the first cluster node holds for a registered UDF file.
// The udf-list hash is not a plain digest of the file bytes, so content is compared
// directly rather than by hash.
func registeredUDFContent(client *uaerospike.Client, filename string) ([]byte, error) {
	nodes := client.GetNodes()
	if len(nodes) == 0 {
		return nil, errors.NewProcessingError("no aerospike nodes available to read UDF %s", filename)
	}

	return udfContentOnNode(nodes[0], filename)
}

// udfContentOnNode returns the body one node holds for a registered UDF file.
func udfContentOnNode(node *aerospike.Node, filename string) ([]byte, error) {
	command := "udf-get:filename=" + filename + ";"

	response, err := node.RequestInfo(aerospike.NewInfoPolicy(), command)
	if err != nil {
		return nil, errors.NewProcessingError("failed to read UDF %s", filename, err)
	}

	for _, field := range strings.Split(response[command], ";") {
		if encoded, found := strings.CutPrefix(field, "content="); found {
			content, decodeErr := base64.StdEncoding.DecodeString(encoded)
			if decodeErr != nil {
				return nil, errors.NewProcessingError("failed to decode UDF %s content", filename, decodeErr)
			}

			return content, nil
		}
	}

	return nil, errors.NewProcessingError("UDF %s response carries no content", filename)
}

// udfOnEveryNode reports whether every node holds want, returning the first differing body
// or read error otherwise. No nodes is not a match.
func udfOnEveryNode[N any](nodes []N, want []byte, read func(N) ([]byte, error)) (bool, []byte, error) {
	if len(nodes) == 0 {
		return false, nil, errors.NewProcessingError("no aerospike nodes available to read UDF")
	}

	for _, node := range nodes {
		body, err := read(node)
		if err != nil {
			return false, nil, err
		}

		if !bytes.Equal(body, want) {
			return false, body, nil
		}
	}

	return true, nil, nil
}

// waitForUDFOnEveryNode polls until every node holds want. RegisterTask.OnComplete only checks
// that each node lists the filename, which an old body under the same name already satisfies.
func waitForUDFOnEveryNode[N any](nodes func() []N, want []byte, read func(N) ([]byte, error), timeout, poll time.Duration) error {
	deadline := time.Now().Add(timeout)

	for {
		ok, _, err := udfOnEveryNode(nodes(), want, read)
		if ok {
			return nil
		}

		if time.Until(deadline) < poll {
			return errors.NewProcessingError("UDF body did not reach every aerospike node within %v", timeout, err)
		}

		time.Sleep(poll)
	}
}

func luaDigest(body []byte) string {
	sum := sha1.Sum(body) //nolint:gosec // identifies a UDF body in log output only

	return hex.EncodeToString(sum[:])
}

// registerLuaIfNecessary ensures required Lua scripts are registered with Aerospike.
// It registers a script that is missing and re-registers one whose registered content
// differs from funcBytes, so a changed script ships even when its package name is unchanged.
//
// Parameters:
//   - logger: For operation logging
//   - client: Aerospike client
//   - funcName: Name for the Lua package
//   - funcBytes: Lua script content
//
// Returns error if registration fails.
func registerLuaIfNecessary(logger ulogger.Logger, client *uaerospike.Client, funcName string, funcBytes []byte) error {
	var (
		udfs    []*aerospike.UDF
		listErr error
	)

	const (
		maxRetries = 5
		retryDelay = 1 * time.Second
	)

	for attempt := 1; attempt <= maxRetries; attempt++ {
		udfs, listErr = client.ListUDF(nil)
		if listErr == nil {
			// Success!
			break
		}

		// Check if the error is a known transient one using errors.As and Matches() with ResultCodes from types package
		var asErr aerospike.Error
		isTransientError := errors.As(listErr, &asErr) && asErr.Matches(types.INVALID_NODE_ERROR, types.TIMEOUT, types.NO_RESPONSE, types.NETWORK_ERROR, types.SERVER_NOT_AVAILABLE, types.NO_AVAILABLE_CONNECTIONS_TO_NODE)

		if isTransientError && attempt < maxRetries {
			logger.Warnf("Failed to list UDFs on attempt %d (cluster initializing?): %v. Retrying in %v...", attempt, listErr, retryDelay)
			time.Sleep(retryDelay)
		} else {
			// Not a transient error, or last attempt failed
			logger.Errorf("Failed to list UDFs after %d attempts: %v", attempt, listErr)
			return listErr
		}
	}
	// If loop finished without error, listErr is nil
	if listErr != nil {
		return listErr
	}

	listed, listedHash := false, ""

	for _, udf := range udfs {
		if udf.Filename == funcName+".lua" {
			listed, listedHash = true, udf.Hash

			break
		}
	}

	cluster := udfCluster[*aerospike.Node]{
		nodes: client.GetNodes,
		read:  func(node *aerospike.Node) ([]byte, error) { return udfContentOnNode(node, funcName+".lua") },
		register: func() error {
			registerLua, err := client.RegisterUDF(nil, funcBytes, funcName+".lua", aerospike.LUA)
			if err != nil {
				return err
			}

			if err = <-registerLua.OnComplete(); err != nil {
				return err
			}

			return nil
		},
		timeout: udfPropagationTimeout,
		poll:    udfPropagationPoll,
	}

	return ensureUDFBody(logger, listed, listedHash, funcName, funcBytes, cluster)
}

// udfCluster is what ensureUDFBody needs from a cluster: its nodes, a per-node body read and a
// register call that returns once every node lists the file.
type udfCluster[N any] struct {
	nodes    func() []N
	read     func(N) ([]byte, error)
	register func() error
	timeout  time.Duration
	poll     time.Duration
}

// ensureUDFBody registers funcBytes unless every node already holds it, then waits for every
// node to hold it. Nodes are read one after another, so two processes embedding different bodies
// under one package name still overwrite each other: bump LuaPackage whenever the Lua changes.
func ensureUDFBody[N any](logger ulogger.Logger, listed bool, listedHash, funcName string, funcBytes []byte, cluster udfCluster[N]) error {
	if listed {
		matches, registered, readErr := udfOnEveryNode(cluster.nodes(), funcBytes, cluster.read)
		if matches {
			logger.Infof("LUA script %s already registered", funcName)

			return nil
		}

		logger.Warnf("LUA script %s is registered with different content (registered sha1 %s, embedded sha1 %s, listed hash %s, read error %v) - re-registering", funcName, luaDigest(registered), luaDigest(funcBytes), listedHash, readErr)
	}

	logger.Infof("LUA script %s not registered - registering", funcName)

	if err := cluster.register(); err != nil {
		return err
	}

	if err := waitForUDFOnEveryNode(cluster.nodes, funcBytes, cluster.read, cluster.timeout, cluster.poll); err != nil {
		return err
	}

	logger.Infof("LUA script %s registered successfully", funcName)

	return nil
}

// LuaStatus represents the status values in LuaMapResponse
type LuaStatus string

// Status constants for LuaMapResponse
const (
	LuaStatusOK    LuaStatus = "OK"
	LuaStatusError LuaStatus = "ERROR"
)

// LuaSignal represents the signal values in LuaMapResponse
type LuaSignal string

// Signal constants for LuaMapResponse
const (
	LuaSignalDAHSet      LuaSignal = "DAHSET"
	LuaSignalDAHUnset    LuaSignal = "DAHUNSET"
	LuaSignalAllSpent    LuaSignal = "ALLSPENT"
	LuaSignalNotAllSpent LuaSignal = "NOTALLSPENT"
	LuaSignalPreserve    LuaSignal = "PRESERVE"
)

// LuaErrorCode represents the error code values in LuaMapResponse
type LuaErrorCode string

// Error code constants for LuaMapResponse
const (
	LuaErrorCodeTxNotFound       LuaErrorCode = "TX_NOT_FOUND"
	LuaErrorCodeConflicting      LuaErrorCode = "CONFLICTING"
	LuaErrorCodeLocked           LuaErrorCode = "LOCKED"
	LuaErrorCodeCreating         LuaErrorCode = "CREATING"
	LuaErrorCodeFrozen           LuaErrorCode = "FROZEN"
	LuaErrorCodeAlreadyFrozen    LuaErrorCode = "ALREADY_FROZEN"
	LuaErrorCodeFrozenUntil      LuaErrorCode = "FROZEN_UNTIL"
	LuaErrorCodeCoinbaseImmature LuaErrorCode = "COINBASE_IMMATURE"
	LuaErrorCodeSpent            LuaErrorCode = "SPENT"
	LuaErrorCodeInvalidSpend     LuaErrorCode = "INVALID_SPEND"
	LuaErrorCodeUtxosNotFound    LuaErrorCode = "UTXOS_NOT_FOUND"
	LuaErrorCodeUtxoNotFound     LuaErrorCode = "UTXO_NOT_FOUND"
	LuaErrorCodeUtxoInvalidSize  LuaErrorCode = "UTXO_INVALID_SIZE"
	LuaErrorCodeUtxoHashMismatch LuaErrorCode = "UTXO_HASH_MISMATCH"
	LuaErrorCodeUtxoNotFrozen    LuaErrorCode = "UTXO_NOT_FROZEN"
	LuaErrorCodeInvalidParameter LuaErrorCode = "INVALID_PARAMETER"
)

// LuaErrorInfo represents an individual error from Lua functions
type LuaErrorInfo struct {
	ErrorCode    LuaErrorCode `json:"errorCode"`
	Message      string       `json:"message"`
	SpendingData string       `json:"spendingData,omitempty"`
}

// LuaMapResponse represents the structured response from Lua functions
type LuaMapResponse struct {
	Status     LuaStatus            `json:"status"`
	ErrorCode  LuaErrorCode         `json:"errorCode,omitempty"`
	Message    string               `json:"message,omitempty"`
	Signal     LuaSignal            `json:"signal,omitempty"`
	BlockIDs   []int                `json:"blockIDs,omitempty"`
	Errors     map[int]LuaErrorInfo `json:"errors,omitempty"`
	ChildCount int                  `json:"childCount,omitempty"`
	// Idempotent lists the spend indexes whose utxo already recorded exactly this
	// spend, so the Lua wrote nothing for them. They succeed, and a rollback
	// reverses them only as utxo.RollbackSet allows, since the spend they matched
	// may be a confirmed, historical one. A native-op server that does not
	// report it fails probeNativeReplayProtection, and spend and spendMulti then
	// run on the UDF path.
	Idempotent []int `json:"idempotent,omitempty"`
	// IdempotentHeights holds, for each idempotent index whose entry recorded one, the block height
	// of the spend it matched. An index with no entry here matched a spend written without a height,
	// which never counts as historical (utxo.IsHistoricalSpend). A native-op server that does not
	// report it fails probeNativeReplayProtection.
	IdempotentHeights map[int]uint32 `json:"-"`
	// Kept is true when an unspend that carried keepBelowHeight left the spend in place, because
	// the spend was recorded below it. The unspend is then a success that cleared nothing.
	Kept bool `json:"kept,omitempty"`
	// IdempotentLanePositions holds, for each idempotent index whose spend item carried the
	// spender's lane position, the spender position the output's slot holds, 0 for none. A server
	// that predates it sends none; laneSlotReplies says whether this one does.
	IdempotentLanePositions map[int]uint64 `json:"-"`
	// LanePosition is the record's own lane position (util/lane), set (HasLanePosition) when the
	// reply carries one: a spendMulti reply when a spend item of the call carried the spender's lane
	// position, or a setMined reply when its laneReply argument asked. A value that is not a valid
	// position is dropped, so the caller gets no position rather than a wrong one.
	LanePosition    uint64 `json:"lanePos,omitempty"`
	HasLanePosition bool   `json:"-"`
	// NoLanePosition is set when the reply carries lanePos 0: the server reports positions and the
	// record has none. A server that does not report them sends no lanePos at all.
	NoLanePosition bool `json:"-"`
	// DeleteAtHeight is the master record's stamped delete-at-height, present only with a DAHSET signal from a Lua package that reports it.
	DeleteAtHeight    int  `json:"deleteAtHeight,omitempty"`
	HasDeleteAtHeight bool `json:"-"`
	// DAHVersion is the master's deleteAtHeight version after the update, present with a DAHSET or DAHUNSET signal and with a paginated master's page state.
	DAHVersion    int64 `json:"dahVer,omitempty"`
	HasDAHVersion bool  `json:"-"`
	// Conflicting is true when a DAHSET signal comes from a conflicting master, which below utxostore_laneMigration lanes is prunable whatever its spent state.
	Conflicting bool `json:"conflicting,omitempty"`
	// OldDeleteAtHeight and OldUnminedSince are the values the native longest-chain mark (sub-op 14)
	// replaced on an external master whose signal fired, for the master restore after a failed page write.
	OldDeleteAtHeight    int  `json:"oldDeleteAtHeight,omitempty"`
	HasOldDeleteAtHeight bool `json:"-"`
	OldUnminedSince      int  `json:"oldUnminedSince,omitempty"`
	HasOldUnminedSince   bool `json:"-"`
	// Debug      string               `json:"debug,omitempty"`
}

// Reset clears all fields of LuaMapResponse so it can be reused via a sync.Pool.
//
// BlockIDs MUST be nil-ed (not truncated to [:0]) because the public contract
// observed by processBatchResultsForSetMined is "BlockIDs != nil iff the Lua
// response actually contained a blockIDs field". parseLuaMapResponseInto only
// writes BlockIDs when the response includes that key — error responses (e.g.
// TX_NOT_FOUND) leave BlockIDs untouched. Truncating to [:0] across pool
// iterations would carry forward a non-nil empty slice from a successful
// previous record and cause the caller to insert the failed record's hash
// into the returned map with an empty value. (See test
// TestAerospike/aerospike_setmined_multi_partial_failure.)
//
// The Errors map is cleared (entries deleted) rather than nil-ed so its backing
// buckets can be reused. parseLuaMapResponseInto explicitly checks the
// respMap["errors"] key existence before writing, so the same nil/empty
// contract concern does not apply — the loop body checks res.Signal and other
// scalar fields rather than relying on r.Errors == nil semantics.
func (r *LuaMapResponse) Reset() {
	r.Status = ""
	r.Idempotent = nil
	r.IdempotentHeights = nil
	r.Kept = false
	r.IdempotentLanePositions = nil
	r.LanePosition = 0
	r.HasLanePosition = false
	r.NoLanePosition = false
	r.ErrorCode = ""
	r.Message = ""
	r.Signal = ""
	r.BlockIDs = nil
	if r.Errors != nil {
		for k := range r.Errors {
			delete(r.Errors, k)
		}
	}
	r.ChildCount = 0
	r.DeleteAtHeight = 0
	r.HasDeleteAtHeight = false
	r.DAHVersion = 0
	r.HasDAHVersion = false
	r.Conflicting = false
	r.OldDeleteAtHeight = 0
	r.HasOldDeleteAtHeight = false
	r.OldUnminedSince = 0
	r.HasOldUnminedSince = false
}

// luaMapResponsePool reuses LuaMapResponse structs across set_mined batch records,
// where each record allocates one response. The pool is scoped to internal hot-loop
// callers (parseLuaMapResponseInto); the public ParseLuaMapResponse still allocates
// fresh structs for the 12+ other callers that don't release back to the pool.
var luaMapResponsePool = sync.Pool{
	New: func() interface{} { return &LuaMapResponse{} },
}

// getLuaMapResponse returns a zeroed LuaMapResponse from the pool.
func getLuaMapResponse() *LuaMapResponse {
	return luaMapResponsePool.Get().(*LuaMapResponse)
}

// putLuaMapResponse returns a LuaMapResponse to the pool after resetting it.
// Callers must not retain references to r or any of its fields after this call.
func putLuaMapResponse(r *LuaMapResponse) {
	if r == nil {
		return
	}
	r.Reset()
	luaMapResponsePool.Put(r)
}

// ParseLuaMapResponse parses the map response from Lua scripts.
// This handles the new structured response format where Lua returns a map.
// The returned struct is freshly allocated; callers that wish to participate
// in pooling should use parseLuaMapResponseInto with a pool-owned destination.
func (s *Store) ParseLuaMapResponse(response interface{}) (*LuaMapResponse, error) {
	result := &LuaMapResponse{}
	if err := s.parseLuaMapResponseInto(response, result); err != nil {
		return nil, err
	}
	return result, nil
}

// parseLuaMapResponseInto parses the Lua map response into the caller-provided
// destination. The destination must be zeroed (e.g. via Reset) before the call.
// This permits sync.Pool-backed reuse of LuaMapResponse across hot batch loops.
func (s *Store) parseLuaMapResponseInto(response interface{}, result *LuaMapResponse) error {
	// Handle the expected map response
	respMap, ok := luaResponseMap(response)
	if !ok {
		return errors.NewProcessingError("expected map response but got %T", response)
	}

	// Parse status
	if status, ok := respMap["status"].(string); ok {
		result.Status = LuaStatus(status)
	} else {
		return errors.NewProcessingError("missing or invalid status in response")
	}

	// Add debug field if it exists
	// if debug, ok := respMap["debug"].(string); ok {
	// 	fmt.Printf("*******************\ndebug: %s\n************************\n", debug)
	// 	result.Debug = debug
	// }

	// Parse optional fields
	if errorCode, ok := respMap["errorCode"].(string); ok {
		result.ErrorCode = LuaErrorCode(errorCode)
	}

	if msg, ok := respMap["message"].(string); ok {
		result.Message = msg
	}

	if signal, ok := respMap["signal"].(string); ok {
		result.Signal = LuaSignal(signal)
	}

	// Parse blockIDs from the Lua/native response slice. luaResponseIntSlice
	// handles both the UDF path's []interface{} and the native dispatcher's
	// typed integer slices (e.g. []int64), preserving compatibility across
	// both transports. The presence of the blockIDs key — even an empty list
	// — yields a non-nil result.BlockIDs (the helper returns make([]int, 0)
	// for an empty input), matching the existing observable contract.
	if blockIDs, ok := respMap["blockIDs"]; ok {
		ids, err := luaResponseIntSlice("blockIDs", blockIDs)
		if err != nil {
			return err
		}
		result.BlockIDs = ids
	}

	// Parse errors map for spendMulti
	if errorsField, ok := respMap["errors"]; ok {
		errMap, ok := luaResponseMap(errorsField)
		if !ok {
			return errors.NewProcessingError("invalid errors type: %T", errorsField)
		}

		if result.Errors == nil {
			result.Errors = make(map[int]LuaErrorInfo, len(errMap))
		}
		for k, v := range errMap {
			offset, ok := luaResponseInt(k)
			if !ok {
				return errors.NewProcessingError("invalid error offset type: %T", k)
			}

			errorObj, ok := luaResponseMap(v)
			if !ok {
				return errors.NewProcessingError("invalid error object type: %T", v)
			}

			errorCode, ok := errorObj["errorCode"].(string)
			if !ok {
				return errors.NewProcessingError("invalid errorCode type in error object")
			}

			errorMessage, ok := errorObj["message"].(string)
			if !ok {
				return errors.NewProcessingError("invalid message type in error object")
			}

			errorInfo := LuaErrorInfo{
				ErrorCode: LuaErrorCode(errorCode),
				Message:   errorMessage,
			}

			// Parse optional spendingData field
			if spendingData, ok := errorObj["spendingData"].(string); ok {
				errorInfo.SpendingData = spendingData
			}

			result.Errors[offset] = errorInfo
		}
	}

	// Parse idempotent list for spendMulti
	// Parsed like blockIDs, through luaResponseIntSlice, because the native
	// dispatcher may encode it as a typed integer slice such as []int64. A bare
	// []interface{} assertion failed that shape. A parse failure completes every
	// spend in the record with a processing error. It does not demote the native
	// path, so every later spend on that dispatcher fails the same way.
	if idempotentField, ok := respMap["idempotent"]; ok {
		offsets, err := luaResponseIntSlice("idempotent", idempotentField)
		if err != nil {
			return errors.NewProcessingError("invalid idempotent list (%T)", idempotentField, err)
		}

		result.Idempotent = append(result.Idempotent[:0], offsets...)
	}

	// Parse the heights recorded with the idempotent matches, keyed by index.
	if heightsField, ok := respMap["idempotentHeights"]; ok {
		heightsMap, ok := luaResponseMap(heightsField)
		if !ok {
			return errors.NewProcessingError("invalid idempotentHeights (%T)", heightsField)
		}

		result.IdempotentHeights = make(map[int]uint32, len(heightsMap))

		for k, v := range heightsMap {
			idx, ok := luaResponseInt(k)
			if !ok {
				return errors.NewProcessingError("invalid idempotentHeights index type: %T", k)
			}

			height, ok := luaResponseInt(v)
			if !ok || height < 0 || height > math.MaxUint32 {
				return errors.NewProcessingError("invalid idempotentHeights height for index %d: %v (%T)", idx, v, v)
			}

			result.IdempotentHeights[idx] = uint32(height)
		}
	}

	if kept, ok := respMap["kept"].(bool); ok {
		result.Kept = kept
	}

	// Parse the slot positions of the idempotent matches, keyed by index. Each travels as a signed
	// integer holding the 64 bits (lane.ToSigned); 0 means the slot holds none.
	if lanesField, ok := respMap[responseIdempotentLanePos]; ok {
		lanesMap, ok := luaResponseMap(lanesField)
		if !ok {
			return errors.NewProcessingError("invalid %s (%T)", responseIdempotentLanePos, lanesField)
		}

		result.IdempotentLanePositions = make(map[int]uint64, len(lanesMap))

		for k, v := range lanesMap {
			idx, ok := luaResponseInt(k)
			if !ok {
				return errors.NewProcessingError("invalid %s index type: %T", responseIdempotentLanePos, k)
			}

			p, ok := luaResponseInt64(v)
			if !ok {
				return errors.NewProcessingError("invalid %s position for index %d: %v (%T)", responseIdempotentLanePos, idx, v, v)
			}

			result.IdempotentLanePositions[idx] = lane.FromSigned(p)
		}
	}

	if v, ok := respMap[responseLanePos]; ok {
		if p, ok := luaResponseInt(v); ok && p == 0 {
			result.NoLanePosition = true
		} else if ok {
			if position := lane.FromSigned(int64(p)); lane.CheckPosition(position) == nil {
				result.LanePosition = position
				result.HasLanePosition = true
			}
		}
	}

	// Parse childCount
	if childCount, ok := respMap["childCount"]; ok {
		if count, ok := luaResponseInt(childCount); ok {
			result.ChildCount = count
		}
	}

	if dah, ok := respMap["deleteAtHeight"]; ok {
		if height, ok := luaResponseInt(dah); ok {
			result.DeleteAtHeight = height
			result.HasDeleteAtHeight = true
		}
	}

	if ver, ok := respMap["dahVer"]; ok {
		if version, ok := luaResponseInt(ver); ok {
			result.DAHVersion = int64(version)
			result.HasDAHVersion = true
		}
	}

	if conflicting, ok := respMap["conflicting"].(bool); ok {
		result.Conflicting = conflicting
	}

	if dah, ok := respMap["oldDeleteAtHeight"]; ok {
		if height, ok := luaResponseInt(dah); ok {
			result.OldDeleteAtHeight = height
			result.HasOldDeleteAtHeight = true
		}
	}

	if since, ok := respMap["oldUnminedSince"]; ok {
		if height, ok := luaResponseInt(since); ok {
			result.OldUnminedSince = height
			result.HasOldUnminedSince = true
		}
	}

	return nil
}

func luaResponseMap(v interface{}) (map[interface{}]interface{}, bool) {
	switch m := v.(type) {
	case map[interface{}]interface{}:
		return m, true
	case map[string]interface{}:
		result := make(map[interface{}]interface{}, len(m))
		for k, v := range m {
			result[k] = v
		}
		return result, true
	default:
		rv := reflect.ValueOf(v)
		if !rv.IsValid() || rv.Kind() != reflect.Map {
			return nil, false
		}

		result := make(map[interface{}]interface{}, rv.Len())
		for _, key := range rv.MapKeys() {
			result[key.Interface()] = rv.MapIndex(key).Interface()
		}
		return result, true
	}
}

// luaResponseIntSlice parses one integer-list field of a Lua or native
// response. field is the response key being parsed, so a malformed payload
// names the field that is actually wrong.
func luaResponseIntSlice(field string, v interface{}) ([]int, error) {
	// Reject byte slices explicitly: a msgpack `bin`-encoded list would
	// otherwise decode byte-by-byte into garbage integers and return success.
	// These fields must arrive as a list of integers on both transports.
	if _, isBytes := v.([]byte); isBytes {
		return nil, errors.NewProcessingError("invalid %s type: %T", field, v)
	}

	rv := reflect.ValueOf(v)
	if !rv.IsValid() || (rv.Kind() != reflect.Slice && rv.Kind() != reflect.Array) {
		return nil, errors.NewProcessingError("invalid %s type: %T", field, v)
	}

	result := make([]int, rv.Len())
	for i := 0; i < rv.Len(); i++ {
		idInt, ok := luaResponseInt(rv.Index(i).Interface())
		if !ok {
			return nil, errors.NewProcessingError("invalid %s entry at index %d", field, i)
		}
		result[i] = idInt
	}

	return result, nil
}

func luaResponseInt(v interface{}) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case int8:
		return int(n), true
	case int16:
		return int(n), true
	case int32:
		return int(n), true
	case int64:
		if n < math.MinInt || n > math.MaxInt {
			return 0, false
		}
		return int(n), true
	case uint:
		if uint64(n) > uint64(math.MaxInt) {
			return 0, false
		}
		return int(n), true
	case uint8:
		return int(n), true
	case uint16:
		return int(n), true
	case uint32:
		if uint64(n) > uint64(math.MaxInt) {
			return 0, false
		}
		return int(n), true
	case uint64:
		if n > uint64(math.MaxInt) {
			return 0, false
		}
		return int(n), true
	default:
		return 0, false
	}
}

// luaResponseInt64 is a 64-bit pattern from a response, such as a lane position: a signed integer
// as it is, and an unsigned one bit for bit, so a value with the top bit set survives either
// encoding.
func luaResponseInt64(v interface{}) (int64, bool) {
	if n, ok := v.(uint64); ok {
		return int64(n), true //nolint:gosec // a bit pattern, not a quantity
	}

	n, ok := luaResponseInt(v)

	return int64(n), ok
}
