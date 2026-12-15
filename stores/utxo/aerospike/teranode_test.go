package aerospike

import (
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func listedUDFHash(t *testing.T, client *uaerospike.Client, filename string) string {
	t.Helper()

	udfs, err := client.ListUDF(nil)
	require.NoError(t, err)

	for _, udf := range udfs {
		if udf.Filename == filename {
			return udf.Hash
		}
	}

	t.Fatalf("UDF %s not listed", filename)

	return ""
}

// TestRegisterLuaIfNecessary_ReRegistersOnContentMismatch verifies that a UDF already
// registered under the package filename but with different content is replaced by the
// embedded script, so a lua change ships even when the package name is unchanged.
func TestRegisterLuaIfNecessary_ReRegistersOnContentMismatch(t *testing.T) {
	logger := ulogger.NewErrorTestLogger(t)
	// The test registers a UDF module, which changes the server, so it takes a server of its own.
	server := acquireOwnTestServerForInternalTests(t)

	client, err := uaerospike.NewClient(server.Host, server.Port)
	require.NoError(t, err)

	t.Cleanup(client.Close)

	const pkg = "teranode_hashtest"

	require.NoError(t, registerLuaIfNecessary(logger, client, pkg, teranodeLUA))

	want := listedUDFHash(t, client, pkg+".lua")
	require.Regexp(t, "^[0-9a-f]{40}$", want)

	stale := append([]byte("-- stale body\n"), teranodeLUA...)

	task, err := client.RegisterUDF(nil, stale, pkg+".lua", aerospike.LUA)
	require.NoError(t, err)
	require.NoError(t, <-task.OnComplete())
	require.NotEqual(t, want, listedUDFHash(t, client, pkg+".lua"), "precondition: the stale body is registered")

	registered, err := registeredUDFContent(client, pkg+".lua")
	require.NoError(t, err)
	require.Equal(t, stale, registered, "precondition: the stale body is what the server holds")

	require.NoError(t, registerLuaIfNecessary(logger, client, pkg, teranodeLUA))
	require.Equal(t, want, listedUDFHash(t, client, pkg+".lua"), "the embedded script must replace the stale body")

	registered, err = registeredUDFContent(client, pkg+".lua")
	require.NoError(t, err)
	require.Equal(t, teranodeLUA, registered)

	require.NoError(t, registerLuaIfNecessary(logger, client, pkg, teranodeLUA))
	require.Equal(t, want, listedUDFHash(t, client, pkg+".lua"), "a matching registration is left untouched")
}

func TestParseLuaMapResponse(t *testing.T) {
	s := &Store{}

	tests := []struct {
		name           string
		response       interface{}
		expectError    bool
		errorContains  string
		validateResult func(t *testing.T, result *LuaMapResponse)
	}{
		{
			name: "valid map response with all fields",
			response: map[interface{}]interface{}{
				"status":     "OK",
				"errorCode":  "TX_NOT_FOUND",
				"message":    "Transaction not found",
				"signal":     "DAHSET",
				"blockIDs":   []interface{}{100, 101, 102},
				"childCount": 5,
				"errors": map[interface{}]interface{}{
					0: map[interface{}]interface{}{
						"errorCode":    "SPENT",
						"message":      "UTXO already spent",
						"spendingData": "deadbeef",
					},
					2: map[interface{}]interface{}{
						"errorCode": "FROZEN",
						"message":   "UTXO is frozen",
					},
				},
			},
			expectError: false,
			validateResult: func(t *testing.T, result *LuaMapResponse) {
				assert.Equal(t, LuaStatusOK, result.Status)
				assert.Equal(t, LuaErrorCodeTxNotFound, result.ErrorCode)
				assert.Equal(t, "Transaction not found", result.Message)
				assert.Equal(t, LuaSignalDAHSet, result.Signal)
				assert.Equal(t, []int{100, 101, 102}, result.BlockIDs)
				assert.Equal(t, 5, result.ChildCount)

				assert.Len(t, result.Errors, 2)
				assert.Equal(t, LuaErrorCodeSpent, result.Errors[0].ErrorCode)
				assert.Equal(t, "UTXO already spent", result.Errors[0].Message)
				assert.Equal(t, "deadbeef", result.Errors[0].SpendingData)

				assert.Equal(t, LuaErrorCodeFrozen, result.Errors[2].ErrorCode)
				assert.Equal(t, "UTXO is frozen", result.Errors[2].Message)
				assert.Empty(t, result.Errors[2].SpendingData)
			},
		},
		{
			name: "native spendMulti error map with int64 keys",
			response: map[interface{}]interface{}{
				"status": "ERROR",
				"errors": map[interface{}]interface{}{
					int64(0): map[interface{}]interface{}{
						"errorCode": "SPENT",
						"message":   "UTXO already spent",
					},
					int64(7): map[interface{}]interface{}{
						"errorCode":    "UTXO_HASH_MISMATCH",
						"message":      "UTXO hash mismatch",
						"spendingData": "001122",
					},
				},
			},
			expectError: false,
			validateResult: func(t *testing.T, result *LuaMapResponse) {
				assert.Equal(t, LuaStatusError, result.Status)
				require.Len(t, result.Errors, 2)
				assert.Equal(t, LuaErrorCodeSpent, result.Errors[0].ErrorCode)
				assert.Equal(t, LuaErrorCodeUtxoHashMismatch, result.Errors[7].ErrorCode)
				assert.Equal(t, "001122", result.Errors[7].SpendingData)
			},
		},
		{
			name: "native response numeric fields with int64 values",
			response: map[interface{}]interface{}{
				"status":     "OK",
				"blockIDs":   []interface{}{int64(100), int64(101), uint64(102)},
				"childCount": int64(5),
			},
			expectError: false,
			validateResult: func(t *testing.T, result *LuaMapResponse) {
				assert.Equal(t, []int{100, 101, 102}, result.BlockIDs)
				assert.Equal(t, 5, result.ChildCount)
			},
		},
		{
			name: "native response with string maps and typed slices",
			response: map[string]interface{}{
				"status":     "ERROR",
				"blockIDs":   []int64{200, 201},
				"childCount": uint16(3),
				"errors": map[int64]interface{}{
					2: map[string]interface{}{
						"errorCode": "FROZEN",
						"message":   "UTXO is frozen",
					},
				},
			},
			expectError: false,
			validateResult: func(t *testing.T, result *LuaMapResponse) {
				assert.Equal(t, LuaStatusError, result.Status)
				assert.Equal(t, []int{200, 201}, result.BlockIDs)
				assert.Equal(t, 3, result.ChildCount)
				require.Len(t, result.Errors, 1)
				assert.Equal(t, LuaErrorCodeFrozen, result.Errors[2].ErrorCode)
				assert.Equal(t, "UTXO is frozen", result.Errors[2].Message)
			},
		},
		{
			// The native dispatcher may encode the idempotent list as a typed
			// integer slice, as it does blockIDs. A bare []interface{} assertion
			// rejected it and failed every spend in the record.
			name: "native response with a typed idempotent slice",
			response: map[string]interface{}{
				"status":     "OK",
				"idempotent": []int64{0, 3},
			},
			expectError: false,
			validateResult: func(t *testing.T, result *LuaMapResponse) {
				assert.Equal(t, []int{0, 3}, result.Idempotent)
			},
		},
		{
			name: "minimal response with only status",
			response: map[interface{}]interface{}{
				"status": "ERROR",
			},
			expectError: false,
			validateResult: func(t *testing.T, result *LuaMapResponse) {
				assert.Equal(t, LuaStatusError, result.Status)
				assert.Empty(t, result.ErrorCode)
				assert.Empty(t, result.Message)
				assert.Empty(t, result.Signal)
				assert.Nil(t, result.BlockIDs)
				assert.Nil(t, result.Errors)
				assert.Zero(t, result.ChildCount)
			},
		},
		{
			name:          "invalid response type - not a map",
			response:      "not a map",
			expectError:   true,
			errorContains: "expected map response but got string",
		},
		{
			name:          "invalid response type - nil",
			response:      nil,
			expectError:   true,
			errorContains: "expected map response but got <nil>",
		},
		{
			name: "missing status field",
			response: map[interface{}]interface{}{
				"message": "No status",
			},
			expectError:   true,
			errorContains: "missing or invalid status in response",
		},
		{
			name: "invalid status type",
			response: map[interface{}]interface{}{
				"status": 123, // Not a string
			},
			expectError:   true,
			errorContains: "missing or invalid status in response",
		},
		{
			name: "invalid blockIDs type",
			response: map[interface{}]interface{}{
				"status":   "OK",
				"blockIDs": "not an array",
			},
			expectError:   true,
			errorContains: "invalid blockIDs type: string",
		},
		{
			name: "invalid blockID value in array",
			response: map[interface{}]interface{}{
				"status":   "OK",
				"blockIDs": []interface{}{100, "not an int", 102},
			},
			expectError:   true,
			errorContains: "invalid blockIDs entry at index 1",
		},
		{
			name: "invalid errors type",
			response: map[interface{}]interface{}{
				"status": "ERROR",
				"errors": "not a map",
			},
			expectError:   true,
			errorContains: "invalid errors type: string",
		},
		{
			name: "invalid error offset type",
			response: map[interface{}]interface{}{
				"status": "ERROR",
				"errors": map[interface{}]interface{}{
					"not_an_int": map[interface{}]interface{}{
						"errorCode": "SPENT",
						"message":   "Error",
					},
				},
			},
			expectError:   true,
			errorContains: "invalid error offset type: string",
		},
		{
			name: "invalid error object type",
			response: map[interface{}]interface{}{
				"status": "ERROR",
				"errors": map[interface{}]interface{}{
					0: "not a map",
				},
			},
			expectError:   true,
			errorContains: "invalid error object type: string",
		},
		{
			name: "missing errorCode in error object",
			response: map[interface{}]interface{}{
				"status": "ERROR",
				"errors": map[interface{}]interface{}{
					0: map[interface{}]interface{}{
						"message": "Error without code",
					},
				},
			},
			expectError:   true,
			errorContains: "invalid errorCode type in error object",
		},
		{
			name: "missing message in error object",
			response: map[interface{}]interface{}{
				"status": "ERROR",
				"errors": map[interface{}]interface{}{
					0: map[interface{}]interface{}{
						"errorCode": "SPENT",
					},
				},
			},
			expectError:   true,
			errorContains: "invalid message type in error object",
		},
		{
			name: "valid childCount",
			response: map[interface{}]interface{}{
				"status":     "OK",
				"childCount": 42,
			},
			expectError: false,
			validateResult: func(t *testing.T, result *LuaMapResponse) {
				assert.Equal(t, 42, result.ChildCount)
			},
		},
		{
			name: "invalid childCount type - ignored",
			response: map[interface{}]interface{}{
				"status":     "OK",
				"childCount": "not a number",
			},
			expectError: false,
			validateResult: func(t *testing.T, result *LuaMapResponse) {
				assert.Zero(t, result.ChildCount)
			},
		},
		{
			name: "empty blockIDs array",
			response: map[interface{}]interface{}{
				"status":   "OK",
				"blockIDs": []interface{}{},
			},
			expectError: false,
			validateResult: func(t *testing.T, result *LuaMapResponse) {
				assert.NotNil(t, result.BlockIDs)
				assert.Len(t, result.BlockIDs, 0)
			},
		},
		{
			name: "all optional fields present",
			response: map[interface{}]interface{}{
				"status":    "OK",
				"errorCode": "LOCKED",
				"message":   "Transaction is locked",
				"signal":    "PRESERVE",
			},
			expectError: false,
			validateResult: func(t *testing.T, result *LuaMapResponse) {
				assert.Equal(t, LuaStatusOK, result.Status)
				assert.Equal(t, LuaErrorCodeLocked, result.ErrorCode)
				assert.Equal(t, "Transaction is locked", result.Message)
				assert.Equal(t, LuaSignalPreserve, result.Signal)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := s.ParseLuaMapResponse(tt.response)

			if tt.expectError {
				assert.Error(t, err)
				if tt.errorContains != "" {
					assert.Contains(t, err.Error(), tt.errorContains)
				}
			} else {
				require.NoError(t, err)
				require.NotNil(t, result)

				if tt.validateResult != nil {
					tt.validateResult(t, result)
				}
			}
		})
	}
}

func TestParseLuaMapResponse_EdgeCases(t *testing.T) {
	s := &Store{}

	t.Run("large error map", func(t *testing.T) {
		// Create a large errors map
		errors := make(map[interface{}]interface{})
		for i := 0; i < 100; i++ {
			errors[i] = map[interface{}]interface{}{
				"errorCode": "SPENT",
				"message":   "UTXO already spent",
			}
		}

		response := map[interface{}]interface{}{
			"status": "ERROR",
			"errors": errors,
		}

		result, err := s.ParseLuaMapResponse(response)
		require.NoError(t, err)
		assert.Len(t, result.Errors, 100)

		// Verify all errors were parsed correctly
		for i := 0; i < 100; i++ {
			assert.Equal(t, LuaErrorCodeSpent, result.Errors[i].ErrorCode)
			assert.Equal(t, "UTXO already spent", result.Errors[i].Message)
		}
	})

	t.Run("special characters in strings", func(t *testing.T) {
		response := map[interface{}]interface{}{
			"status":  "ERROR",
			"message": "Error with special chars: \n\t\"quotes\" and 'apostrophes'",
			"errors": map[interface{}]interface{}{
				0: map[interface{}]interface{}{
					"errorCode":    "SPENT",
					"message":      "Unicode: 你好世界 🌍",
					"spendingData": "00112233445566778899aabbccddeeff",
				},
			},
		}

		result, err := s.ParseLuaMapResponse(response)
		require.NoError(t, err)
		assert.Contains(t, result.Message, "special chars")
		assert.Contains(t, result.Errors[0].Message, "你好世界")
	})

	t.Run("mixed type keys in errors map", func(t *testing.T) {
		// This should fail as we expect int keys
		response := map[interface{}]interface{}{
			"status": "ERROR",
			"errors": map[interface{}]interface{}{
				0:     map[interface{}]interface{}{"errorCode": "SPENT", "message": "msg1"},
				"key": map[interface{}]interface{}{"errorCode": "FROZEN", "message": "msg2"},
			},
		}

		_, err := s.ParseLuaMapResponse(response)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid error offset type: string")
	})
}

func TestParseLuaMapResponse_Conflicting(t *testing.T) {
	s := &Store{}

	tests := []struct {
		name     string
		response interface{}
		want     bool
	}{
		{"udf shape true", map[interface{}]interface{}{"status": "OK", "signal": "DAHSET", "conflicting": true}, true},
		{"native shape true", map[string]interface{}{"status": "OK", "signal": "DAHSET", "conflicting": true}, true},
		{"explicit false", map[interface{}]interface{}{"status": "OK", "signal": "DAHSET", "conflicting": false}, false},
		{"absent", map[interface{}]interface{}{"status": "OK", "signal": "DAHSET"}, false},
		{"non bool ignored", map[interface{}]interface{}{"status": "OK", "conflicting": 1}, false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			res, err := s.ParseLuaMapResponse(tc.response)
			require.NoError(t, err)
			require.Equal(t, tc.want, res.Conflicting)
		})
	}

	t.Run("reset clears", func(t *testing.T) {
		r := &LuaMapResponse{Conflicting: true}
		r.Reset()
		require.False(t, r.Conflicting)
	})
}

func TestLuaDigest(t *testing.T) {
	require.Equal(t, "da39a3ee5e6b4b0d3255bfef95601890afd80709", luaDigest(nil))
	require.Equal(t, "a9993e364706816aba3e25717850c26c9cd0d89d", luaDigest([]byte("abc")))
}

// A UDF counts as registered only when every node holds the embedded body, so one stale node
// must force a re-register and hold the post-register wait until it catches up.
func TestUDFOnEveryNode(t *testing.T) {
	want := []byte("fresh")
	readErr := errors.NewProcessingError("read failed")

	tests := []struct {
		name      string
		bodies    map[string][]byte
		nodes     []string
		wantMatch bool
		wantBody  []byte
		wantErr   bool
	}{
		{name: "all nodes fresh", nodes: []string{"a", "b"}, bodies: map[string][]byte{"a": want, "b": want}, wantMatch: true},
		{name: "one node stale", nodes: []string{"a", "b"}, bodies: map[string][]byte{"a": want, "b": []byte("stale")}, wantBody: []byte("stale")},
		{name: "read error", nodes: []string{"a", "b"}, bodies: map[string][]byte{"a": want}, wantErr: true},
		{name: "no nodes", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			read := func(node string) ([]byte, error) {
				body, ok := tt.bodies[node]
				if !ok {
					return nil, readErr
				}

				return body, nil
			}

			match, body, err := udfOnEveryNode(tt.nodes, want, read)
			require.Equal(t, tt.wantMatch, match)
			require.Equal(t, tt.wantBody, body)
			require.Equal(t, tt.wantErr, err != nil)
		})
	}

	t.Run("wait returns once the stale node catches up", func(t *testing.T) {
		reads := 0
		read := func(node string) ([]byte, error) {
			reads++
			if node == "b" && reads < 6 {
				return []byte("stale"), nil
			}

			return want, nil
		}

		nodes := func() []string { return []string{"a", "b"} }
		require.NoError(t, waitForUDFOnEveryNode(nodes, want, read, time.Second, time.Millisecond))
		require.GreaterOrEqual(t, reads, 6)
	})

	t.Run("wait fails when a node never catches up", func(t *testing.T) {
		read := func(node string) ([]byte, error) {
			if node == "b" {
				return []byte("stale"), nil
			}

			return want, nil
		}

		nodes := func() []string { return []string{"a", "b"} }
		require.Error(t, waitForUDFOnEveryNode(nodes, want, read, 20*time.Millisecond, time.Millisecond))
	})
}

// Registration must catch a stale body on any node, not only the first, and must not return
// until the registered body has reached every node.
func TestEnsureUDFBody(t *testing.T) {
	fresh, stale := []byte("fresh"), []byte("stale")

	tests := []struct {
		name          string
		listed        bool
		before        []byte // second node's body before registering; nil reads as an error
		after         []byte // second node's body once registered
		wantRegisters int
		wantErr       bool
	}{
		{name: "every node fresh", listed: true, before: fresh, after: fresh, wantRegisters: 0},
		{name: "second node stale", listed: true, before: stale, after: fresh, wantRegisters: 1},
		{name: "not listed", listed: false, before: stale, after: fresh, wantRegisters: 1},
		{name: "second node read fails", listed: true, before: nil, after: fresh, wantRegisters: 1},
		{name: "second node never catches up", listed: true, before: stale, after: stale, wantRegisters: 1, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			second := tt.before
			registers := 0

			cluster := udfCluster[string]{
				nodes: func() []string { return []string{"first", "second"} },
				read: func(node string) ([]byte, error) {
					if node == "second" {
						if second == nil {
							return nil, errors.NewProcessingError("read failed")
						}

						return second, nil
					}

					return fresh, nil
				},
				register: func() error {
					registers++
					second = tt.after

					return nil
				},
				timeout: 20 * time.Millisecond,
				poll:    time.Millisecond,
			}

			err := ensureUDFBody(ulogger.TestLogger{}, tt.listed, "", "pkg", fresh, cluster)
			require.Equal(t, tt.wantErr, err != nil, "err: %v", err)
			require.Equal(t, tt.wantRegisters, registers)
		})
	}
}

func TestRegisterLuaIfNecessary_ReregistersChangedContent(t *testing.T) {
	logger := ulogger.NewErrorTestLogger(t)

	srv := acquireOwnTestServerForInternalTests(t)

	client, err := uaerospike.NewClient(srv.Host, srv.Port)
	require.NoError(t, err)

	t.Cleanup(client.Close)

	const (
		pkg      = "reregtest_v1"
		filename = pkg + ".lua"
	)

	stale := []byte("function probe() return 1 end\n")
	fresh := []byte("function probe() return 2 end\n")

	_, err = registeredUDFContent(client, filename)
	require.Error(t, err, "an unregistered file must not read as content")

	require.NoError(t, registerLuaIfNecessary(logger, client, pkg, stale))

	got, err := registeredUDFContent(client, filename)
	require.NoError(t, err)
	require.Equal(t, stale, got, "a missing package must be registered")

	require.NoError(t, registerLuaIfNecessary(logger, client, pkg, fresh))

	got, err = registeredUDFContent(client, filename)
	require.NoError(t, err)
	require.Equal(t, fresh, got, "a package with changed content must be re-registered under the same name")

	require.NoError(t, registerLuaIfNecessary(logger, client, pkg, fresh))

	got, err = registeredUDFContent(client, filename)
	require.NoError(t, err)
	require.Equal(t, fresh, got, "identical content must be left in place")

	udfs, err := client.ListUDF(nil)
	require.NoError(t, err)

	count := 0

	for _, udf := range udfs {
		if udf.Filename == filename {
			count++
		}
	}

	require.Equal(t, 1, count)
}

// A reply's lanePos is the spent record's position, 0 when the server says the record holds none,
// and absent when the server says nothing; only 0 lets a spender treat the record as holding none.
func TestParseLuaMapResponse_LanePosition(t *testing.T) {
	s := &Store{}
	position := lane.Pack(201, 7)

	for _, tc := range []struct {
		name          string
		response      interface{}
		has, noneSaid bool
	}{
		{"a position", map[interface{}]interface{}{"status": "OK", "lanePos": int(lane.ToSigned(position))}, true, false},
		{"none said", map[interface{}]interface{}{"status": "OK", "lanePos": 0}, false, true},
		{"nothing said", map[interface{}]interface{}{"status": "OK"}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res, err := s.ParseLuaMapResponse(tc.response)
			require.NoError(t, err)
			require.Equal(t, tc.has, res.HasLanePosition)
			require.Equal(t, tc.noneSaid, res.NoLanePosition)

			if tc.has {
				require.Equal(t, position, res.LanePosition)
			}

			res.Reset()
			require.False(t, res.NoLanePosition)
		})
	}
}

// TestLuaMapResponseResetClearsIdempotent: responses are pooled, so Reset must
// drop the idempotent indexes. A stale list would mark the next response's
// fresh writes as idempotent matches, and a failed call would then leave those
// writes in place, spent by a transaction the store does not hold.
func TestLuaMapResponseResetClearsIdempotent(t *testing.T) {
	s := &Store{}

	res, err := s.ParseLuaMapResponse(map[interface{}]interface{}{
		"status":            "OK",
		"idempotent":        []interface{}{0, 2},
		"idempotentHeights": map[interface{}]interface{}{0: 1200, 2: int64(1300)},
	})
	require.NoError(t, err)
	require.Equal(t, []int{0, 2}, res.Idempotent, "fixture: the list is parsed")
	require.Equal(t, map[int]uint32{0: 1200, 2: 1300}, res.IdempotentHeights, "fixture: the heights are parsed")

	res.Reset()
	require.Nil(t, res.Idempotent)
	require.Nil(t, res.IdempotentHeights)
}
