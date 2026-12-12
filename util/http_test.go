package util

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMain disables SSRF protection for the entire package during tests because
// httptest.NewServer binds to 127.0.0.1, which the dial-level guard would otherwise
// block. Tests that specifically exercise SSRF protection re-enable it locally.
func TestMain(m *testing.M) {
	SetSSRFProtection(false)
	os.Exit(m.Run())
}

func TestDoHTTPRequestGET(t *testing.T) {
	// Create a test server that returns JSON
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, err := w.Write([]byte(`{"message": "success"}`))
		require.NoError(t, err)
	}))
	defer server.Close()

	ctx := context.Background()
	response, err := DoHTTPRequest(ctx, server.URL)

	require.NoError(t, err)
	assert.Equal(t, `{"message": "success"}`, string(response))
}

func TestDoHTTPRequestPOST(t *testing.T) {
	requestBody := []byte(`{"data": "test"}`)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "application/octet-stream", r.Header.Get("Content-Type"))

		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		assert.Equal(t, requestBody, body)

		w.WriteHeader(http.StatusCreated)
		_, err = w.Write([]byte(`{"created": true}`))
		require.NoError(t, err)
	}))
	defer server.Close()

	ctx := context.Background()
	response, err := DoHTTPRequest(ctx, server.URL, requestBody)

	require.NoError(t, err)
	assert.Equal(t, `{"created": true}`, string(response))
}

func TestDoHTTPRequestWithTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Simulate a slow server
		time.Sleep(200 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
		_, err := w.Write([]byte("slow response"))
		require.NoError(t, err)
	}))
	defer server.Close()

	// Test with context timeout shorter than server delay
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	_, err := DoHTTPRequest(ctx, server.URL)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "context deadline exceeded")
}

func TestDoHTTPRequestDefaultTimeoutInMilliseconds(t *testing.T) {
	// This test verifies that the default timeout is in milliseconds, not seconds
	// The http_timeout setting is 1000, which should be 1000ms (1 second), not 1000 seconds
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Simulate a server that responds after 500ms - should succeed with 1000ms timeout
		time.Sleep(500 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
		_, err := w.Write([]byte("response after 500ms"))
		require.NoError(t, err)
	}))
	defer server.Close()

	// Use context without deadline to trigger default timeout
	ctx := context.Background()

	start := time.Now()
	response, err := DoHTTPRequest(ctx, server.URL)
	duration := time.Since(start)

	// Should succeed because server responds in 500ms and default timeout is 1000ms
	require.NoError(t, err)
	assert.Equal(t, "response after 500ms", string(response))

	// Verify the request completed in a reasonable time (under 2 seconds)
	// If timeout was 1000 seconds, this test would pass but take forever
	assert.Less(t, duration, 2*time.Second, "Request should complete quickly with millisecond timeout")
}

func TestDoHTTPRequestWithExistingDeadline(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, err := w.Write([]byte("response"))
		require.NoError(t, err)
	}))
	defer server.Close()

	// Create context with existing deadline
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	response, err := DoHTTPRequest(ctx, server.URL)
	require.NoError(t, err)
	assert.Equal(t, "response", string(response))
}

func TestDoHTTPRequestNotFound(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, err := w.Write([]byte("not found"))
		require.NoError(t, err)
	}))
	defer server.Close()

	ctx := context.Background()
	_, err := DoHTTPRequest(ctx, server.URL)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "404")
	require.ErrorIs(t, err, errors.ErrNotFound)
	assert.NotContains(t, err.Error(), "not found", "the response body must not reach the error")
}

// TestBuildHTTPErrorBodyNeverReachesError pins that no byte of a non-2xx body reaches
// the error, for every status class and caller. The body is whatever answers at a
// peer-chosen URL — possibly an internal service — and the error is logged, stored as
// the peer's LastCatchupError and served by the Asset /peers endpoint
// (bitcoin-sv/teranode#4855). Leaving the body out also removes any way for a peer to
// forge log lines or plant terminal escapes through it.
func TestBuildHTTPErrorBodyNeverReachesError(t *testing.T) {
	const secret = "SECRET-4855"

	hostileBody := secret + "\nERROR forged log line\x1b[31m\x00" + strings.Repeat("A", 8*1024)

	callers := map[string]func(ctx context.Context, url string) error{
		"unbounded": func(ctx context.Context, url string) error {
			_, err := DoHTTPRequest(ctx, url)
			return err
		},
		"bounded": func(ctx context.Context, url string) error {
			_, err := DoHTTPRequestBounded(ctx, url, 1024)
			return err
		},
		"streaming": func(ctx context.Context, url string) error {
			_, err := DoHTTPRequestBodyReader(ctx, url)
			return err
		},
	}

	for _, status := range []int{http.StatusNotFound, http.StatusTooManyRequests, http.StatusInternalServerError,
		http.StatusServiceUnavailable} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(status)
			_, _ = w.Write([]byte(hostileBody))
		}))
		t.Cleanup(server.Close)

		for name, call := range callers {
			t.Run(fmt.Sprintf("%d/%s", status, name), func(t *testing.T) {
				err := call(context.Background(), server.URL)
				require.Error(t, err)

				msg := err.Error()
				require.NotContains(t, msg, secret)
				require.NotContains(t, msg, "forged log line")
				require.NotContains(t, msg, "\n")
				require.NotContains(t, msg, "\x1b")
				require.NotContains(t, msg, "AAAA")
				require.Contains(t, msg, fmt.Sprintf("returned status code [%d]", status))
			})
		}
	}
}

func TestDoHTTPRequestServerError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, err := w.Write([]byte("internal server error"))
		require.NoError(t, err)
	}))
	defer server.Close()

	ctx := context.Background()
	_, err := DoHTTPRequest(ctx, server.URL)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "500")
	assert.NotContains(t, err.Error(), "internal server error", "the response body must not reach the error")
}

func TestDoHTTPRequestServerErrorNoBody(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		// There is no "body" written
	}))
	defer server.Close()

	ctx := context.Background()
	_, err := DoHTTPRequest(ctx, server.URL)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "400")
	assert.NotContains(t, err.Error(), "with body")
}

func TestDoHTTPRequestHTMLResponse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		w.WriteHeader(http.StatusOK)
		_, err := w.Write([]byte("<html><body>Error page</body></html>"))
		require.NoError(t, err)
	}))
	defer server.Close()

	ctx := context.Background()
	_, err := DoHTTPRequest(ctx, server.URL)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "returned HTML")
	assert.Contains(t, err.Error(), "assume bad URL")
}

func TestDoHTTPRequestInvalidURL(t *testing.T) {
	ctx := context.Background()
	_, err := DoHTTPRequest(ctx, "invalid-url")

	require.Error(t, err)
	// Non-http URL passes SSRF validation but fails at HTTP client level
	assert.Contains(t, err.Error(), "failed to do http request")
}

func TestDoHTTPRequestConnectionError(t *testing.T) {
	ctx := context.Background()
	// Use a port that should be closed
	_, err := DoHTTPRequest(ctx, "http://localhost:99999")

	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to do http request")
}

func TestDoHTTPRequestBodyReaderGET(t *testing.T) {
	responseData := `{"message": "success"}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, err := w.Write([]byte(responseData))
		require.NoError(t, err)
	}))
	defer server.Close()

	ctx := context.Background()
	reader, err := DoHTTPRequestBodyReader(ctx, server.URL)
	require.NoError(t, err)
	defer func(reader io.ReadCloser) {
		_ = reader.Close()
	}(reader)

	body, err := io.ReadAll(reader)
	require.NoError(t, err)
	assert.Equal(t, responseData, string(body))
}

func TestDoHTTPRequestBodyReaderPOST(t *testing.T) {
	requestBody := []byte(`{"data": "test"}`)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "application/octet-stream", r.Header.Get("Content-Type"))

		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		assert.Equal(t, requestBody, body)

		w.WriteHeader(http.StatusOK)
		_, err = w.Write([]byte(`{"processed": true}`))
		require.NoError(t, err)
	}))
	defer server.Close()

	ctx := context.Background()
	reader, err := DoHTTPRequestBodyReader(ctx, server.URL, requestBody)
	require.NoError(t, err)
	defer func(reader io.ReadCloser) {
		_ = reader.Close()
	}(reader)

	body, err := io.ReadAll(reader)
	require.NoError(t, err)
	assert.Equal(t, `{"processed": true}`, string(body))
}

func TestDoHTTPRequestBodyReaderError(t *testing.T) {
	ctx := context.Background()
	reader, err := DoHTTPRequestBodyReader(ctx, "invalid-url")

	assert.Nil(t, reader)
	require.Error(t, err)
	// Non-http URL passes SSRF validation but fails at HTTP client level
	assert.Contains(t, err.Error(), "failed to do http request")
}

func TestDoHTTPRequestBodyReaderServerError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, err := w.Write([]byte("server error"))
		require.NoError(t, err)
	}))
	defer server.Close()

	ctx := context.Background()
	reader, err := DoHTTPRequestBodyReader(ctx, server.URL)

	assert.Nil(t, reader)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "500")
}

func TestDoHTTPRequestBodyReaderNoTimeoutOnSlowStream(t *testing.T) {
	// This test verifies that DoHTTPRequestBodyReader successfully completes
	// for quick responses, proving the streaming timeout is long enough
	responseData := []byte("streaming response data")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		_, err := w.Write(responseData)
		require.NoError(t, err)
	}))
	defer server.Close()

	// Context without timeout - function should apply streaming timeout (5 min default)
	ctx := context.Background()
	reader, err := DoHTTPRequestBodyReader(ctx, server.URL)
	require.NoError(t, err)
	require.NotNil(t, reader)
	defer func(reader io.ReadCloser) {
		_ = reader.Close()
	}(reader)

	body, err := io.ReadAll(reader)
	require.NoError(t, err)
	assert.Equal(t, responseData, body)
}

func TestDoHTTPRequestBodyReaderWithShortTimeout(t *testing.T) {
	// This test uses a custom short streaming timeout to actually verify timeout behavior
	// Save and restore the original timeout
	originalTimeout := httpStreamingTimeout
	httpStreamingTimeout = 500 // 500ms for testing - enough for connection but not for slow read
	defer func() {
		httpStreamingTimeout = originalTimeout
	}()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		// Write some data immediately
		flusher, ok := w.(http.Flusher)
		require.True(t, ok, "Expected http.ResponseWriter to be an http.Flusher")
		_, _ = w.Write([]byte("starting..."))
		flusher.Flush()

		// Sleep longer than timeout - this should cause the read to fail
		time.Sleep(1 * time.Second)
		_, _ = w.Write([]byte("this should not be received"))
	}))
	defer server.Close()

	ctx := context.Background()
	reader, err := DoHTTPRequestBodyReader(ctx, server.URL)
	require.NoError(t, err)
	require.NotNil(t, reader)
	defer func(reader io.ReadCloser) {
		_ = reader.Close()
	}(reader)

	// Reading should fail due to timeout while reading the body
	_, err = io.ReadAll(reader)
	// Should get an error because the server is too slow
	require.Error(t, err, "Should get timeout error on slow stream")
}

func TestDoHTTPRequestBodyReaderRespectsExistingDeadline(t *testing.T) {
	// This test verifies that DoHTTPRequestBodyReader respects an existing context deadline
	// We do this by setting a very short deadline and ensuring it times out quickly
	// (rather than waiting for the 5-minute streaming timeout)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		// Write initial data
		_, _ = w.Write([]byte("start"))
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		// Sleep for 2 seconds - longer than our 100ms deadline
		time.Sleep(2 * time.Second)
		_, _ = w.Write([]byte("should timeout before this"))
	}))
	defer server.Close()

	// Context with very short 100ms timeout (much shorter than 5-minute streaming default)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	start := time.Now()
	reader, err := DoHTTPRequestBodyReader(ctx, server.URL)
	require.NoError(t, err)
	require.NotNil(t, reader)
	defer func(reader io.ReadCloser) {
		_ = reader.Close()
	}(reader)

	// This should timeout due to our 100ms deadline, not the 5-minute streaming timeout
	_, err = io.ReadAll(reader)
	elapsed := time.Since(start)

	// Should fail with timeout
	require.Error(t, err, "Should timeout with custom deadline")
	// Should have timed out quickly (within 1 second), not after 5 minutes
	assert.Less(t, elapsed, 2*time.Second, "Should respect short custom deadline, not wait for streaming timeout")
}

func TestDoHTTPRequestEmptyRequestBody(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Empty slice still triggers POST because len(requestBody) > 0
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "application/octet-stream", r.Header.Get("Content-Type"))
		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		assert.Equal(t, []byte{}, body)

		w.WriteHeader(http.StatusOK)
		_, err = w.Write([]byte("ok"))
		require.NoError(t, err)
	}))
	defer server.Close()

	ctx := context.Background()
	// Pass empty byte slice - becomes POST because len > 0
	response, err := DoHTTPRequest(ctx, server.URL, []byte{})
	require.NoError(t, err)
	assert.Equal(t, "ok", string(response))
}

func TestDoHTTPRequestNilRequestBody(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		w.WriteHeader(http.StatusOK)
		_, err := w.Write([]byte("ok"))
		require.NoError(t, err)
	}))
	defer server.Close()

	ctx := context.Background()
	// Pass nil byte slice - should still be GET
	response, err := DoHTTPRequest(ctx, server.URL, nil)
	require.NoError(t, err)
	assert.Equal(t, "ok", string(response))
}

func TestDoHTTPRequestMultipleRequestBodies(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "application/octet-stream", r.Header.Get("Content-Type"))

		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		// Should use the first non-nil body
		assert.Equal(t, "first", string(body))

		w.WriteHeader(http.StatusOK)
		_, err = w.Write([]byte("ok"))
		require.NoError(t, err)
	}))
	defer server.Close()

	ctx := context.Background()
	// Pass multiple request bodies - should use first one
	response, err := DoHTTPRequest(ctx, server.URL, []byte("first"), []byte("second"))
	require.NoError(t, err)
	assert.Equal(t, "ok", string(response))
}

func TestDoHTTPRequestServerErrorWithNilBody(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		// Empty body which results in b == nil after ReadAll of empty body
	}))
	defer server.Close()

	ctx := context.Background()
	_, err := DoHTTPRequest(ctx, server.URL)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "500")
	assert.NotContains(t, err.Error(), "with body")
}

func TestDoHTTPRequestLargeResponse(t *testing.T) {
	// Create a large response (1MB)
	largeData := strings.Repeat("x", 1024*1024)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, err := w.Write([]byte(largeData))
		require.NoError(t, err)
	}))
	defer server.Close()

	ctx := context.Background()
	response, err := DoHTTPRequest(ctx, server.URL)
	require.NoError(t, err)
	assert.Equal(t, largeData, string(response))
}

func TestDoHTTPRequestJSONResponse(t *testing.T) {
	testData := map[string]interface{}{
		"id":      123,
		"name":    "test",
		"active":  true,
		"details": map[string]string{"key": "value"},
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		err := json.NewEncoder(w).Encode(testData)
		require.NoError(t, err)
	}))
	defer server.Close()

	ctx := context.Background()
	response, err := DoHTTPRequest(ctx, server.URL)
	require.NoError(t, err)

	var parsed map[string]interface{}
	err = json.Unmarshal(response, &parsed)
	require.NoError(t, err)
	assert.Equal(t, float64(123), parsed["id"]) // JSON numbers become float64
	assert.Equal(t, "test", parsed["name"])
	assert.Equal(t, true, parsed["active"])
}

func TestDoHTTPRequestBounded_HappyPath(t *testing.T) {
	responseData := []byte(`{"message": "success"}`)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, err := w.Write(responseData)
		require.NoError(t, err)
	}))
	defer server.Close()

	ctx := context.Background()
	response, err := DoHTTPRequestBounded(ctx, server.URL, 1024)

	require.NoError(t, err)
	assert.Equal(t, responseData, response)
}

func TestDoHTTPRequestBounded_POST(t *testing.T) {
	requestBody := []byte(`{"data": "test"}`)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "application/octet-stream", r.Header.Get("Content-Type"))

		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		assert.Equal(t, requestBody, body)

		w.WriteHeader(http.StatusOK)
		_, err = w.Write([]byte(`{"processed": true}`))
		require.NoError(t, err)
	}))
	defer server.Close()

	ctx := context.Background()
	response, err := DoHTTPRequestBounded(ctx, server.URL, 1024, requestBody)

	require.NoError(t, err)
	assert.Equal(t, `{"processed": true}`, string(response))
}

func TestDoHTTPRequestBounded_BodyEqualToLimit(t *testing.T) {
	// Boundary case: server returns exactly maxBytes — must succeed.
	const limit = 32
	responseData := []byte(strings.Repeat("a", limit))

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, err := w.Write(responseData)
		require.NoError(t, err)
	}))
	defer server.Close()

	ctx := context.Background()
	response, err := DoHTTPRequestBounded(ctx, server.URL, int64(limit))

	require.NoError(t, err)
	assert.Equal(t, responseData, response)
	assert.Len(t, response, limit)
}

func TestDoHTTPRequestBounded_BodyExceedsLimit(t *testing.T) {
	// Server returns more than maxBytes — must return a typed error and not allocate the whole body.
	const limit = 16
	responseData := []byte(strings.Repeat("x", limit*4))

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, err := w.Write(responseData)
		require.NoError(t, err)
	}))
	defer server.Close()

	ctx := context.Background()
	response, err := DoHTTPRequestBounded(ctx, server.URL, int64(limit))

	require.Error(t, err)
	assert.Nil(t, response)
	assert.True(t, errors.Is(err, errors.ErrExternal), "expected ErrExternal, got %v", err)
	assert.Contains(t, err.Error(), "exceeds")
}

func TestDoHTTPRequestBounded_BodyOneByteOverLimit(t *testing.T) {
	// Off-by-one boundary: maxBytes+1 bytes must fail.
	const limit = 32
	responseData := []byte(strings.Repeat("b", limit+1))

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, err := w.Write(responseData)
		require.NoError(t, err)
	}))
	defer server.Close()

	ctx := context.Background()
	response, err := DoHTTPRequestBounded(ctx, server.URL, int64(limit))

	require.Error(t, err)
	assert.Nil(t, response)
	assert.True(t, errors.Is(err, errors.ErrExternal))
}

func TestDoHTTPRequestBounded_NotFound(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, err := w.Write([]byte("not found"))
		require.NoError(t, err)
	}))
	defer server.Close()

	ctx := context.Background()
	_, err := DoHTTPRequestBounded(ctx, server.URL, 1024)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "404")
}

func TestDoHTTPRequestBounded_Timeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(200 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("slow response"))
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	_, err := DoHTTPRequestBounded(ctx, server.URL, 1024)
	require.Error(t, err)
}

// Benchmark tests
func BenchmarkDoHTTPRequest_GET(b *testing.B) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, err := w.Write([]byte("benchmark response"))
		require.NoError(b, err)
	}))
	defer server.Close()

	ctx := context.Background()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		_, err := DoHTTPRequest(ctx, server.URL)
		require.NoError(b, err)
	}
}

func BenchmarkDoHTTPRequest_POST(b *testing.B) {
	requestBody := []byte(`{"benchmark": true}`)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, err := w.Write([]byte("benchmark response"))
		require.NoError(b, err)
	}))
	defer server.Close()

	ctx := context.Background()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		_, err := DoHTTPRequest(ctx, server.URL, requestBody)
		require.NoError(b, err)
	}
}

func BenchmarkDoHTTPRequestBodyReader_GET(b *testing.B) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, err := w.Write([]byte("benchmark response"))
		require.NoError(b, err)
	}))
	defer server.Close()

	ctx := context.Background()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		reader, err := DoHTTPRequestBodyReader(ctx, server.URL)
		require.NoError(b, err)
		_, err = io.ReadAll(reader)
		require.NoError(b, err)
		_ = reader.Close()
	}
}

func TestDoHTTPRequest_ReadBodyError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		// Force connection close to cause read error
		w.Header().Set("Connection", "close")
		hj, ok := w.(http.Hijacker)
		if ok {
			conn, _, _ := hj.Hijack()
			_ = conn.Close()
		}
	}))
	defer server.Close()

	ctx := context.Background()
	_, err := DoHTTPRequest(ctx, server.URL)

	// This might pass or fail depending on timing, but exercises the read error path
	if err != nil {
		assert.Contains(t, err.Error(), "failed to read body")
	}
}

func TestDoHTTPRequest_ErrorResponseBodyReadError(t *testing.T) {
	// This test is tricky - we need to create a server that returns an error status
	// but has a body that will fail to read. This is hard to simulate reliably.
	// For now, we'll test the normal error path which is already well covered.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, err := w.Write([]byte("server error"))
		require.NoError(t, err)
	}))
	defer server.Close()

	ctx := context.Background()
	_, err := DoHTTPRequest(ctx, server.URL)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "500")
	assert.NotContains(t, err.Error(), "server error", "the response body must not reach the error")
}

func TestDoHTTPRequest_NilFirstRequestBody(t *testing.T) {
	// Test with first element nil but slice not empty
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method) // Should be GET because first body is nil
		w.WriteHeader(http.StatusOK)
		_, err := w.Write([]byte("ok"))
		require.NoError(t, err)
	}))
	defer server.Close()

	ctx := context.Background()
	// Pass nil as first element - should be GET
	response, err := DoHTTPRequest(ctx, server.URL, nil)
	require.NoError(t, err)
	assert.Equal(t, "ok", string(response))
}

func TestDoHTTPRequest_ErrorResponseNilBody(t *testing.T) {
	// Test error response with nil body to cover that path
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		// Write nothing - body will be non-nil but ReadAll will return empty slice
	}))
	defer server.Close()

	ctx := context.Background()
	_, err := DoHTTPRequest(ctx, server.URL)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "400")
	assert.NotContains(t, err.Error(), "with body")
}

func TestDoHTTPRequest_CreateRequestError(t *testing.T) {
	SetSSRFProtection(true)
	defer SetSSRFProtection(false)
	// Test with malformed URL that will fail validation/request creation
	ctx := context.Background()
	_, err := DoHTTPRequest(ctx, "ht\ttp://invalid-url-with-control-char")

	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid URL")
}

func TestValidateURL(t *testing.T) {
	SetSSRFProtection(true)
	defer SetSSRFProtection(false)

	tests := []struct {
		name    string
		url     string
		wantErr bool
		errMsg  string
	}{
		{
			name:    "valid https URL",
			url:     "https://example.com/path",
			wantErr: false,
		},
		{
			name:    "valid http URL",
			url:     "http://example.com/path",
			wantErr: false,
		},
		{
			name:    "skip ftp scheme",
			url:     "ftp://example.com/file",
			wantErr: false,
		},
		{
			name:    "skip file scheme",
			url:     "file:///etc/passwd",
			wantErr: false,
		},
		{
			name:    "allow loopback IPv4",
			url:     "http://127.0.0.1:8080/path",
			wantErr: false,
		},
		{
			name:    "allow localhost",
			url:     "http://localhost:8080/path",
			wantErr: false,
		},
		{
			name:    "allow private 10.x",
			url:     "http://10.0.0.1/path",
			wantErr: false,
		},
		{
			name:    "allow private 192.168.x",
			url:     "http://192.168.1.1/path",
			wantErr: false,
		},
		{
			name:    "allow private 172.16.x",
			url:     "http://172.16.0.1/path",
			wantErr: false,
		},
		{
			name:    "reject link-local 169.254.x",
			url:     "http://169.254.169.254/latest/meta-data",
			wantErr: true,
			errMsg:  "blocked IP",
		},
		{
			name:    "skip non-http scheme",
			url:     "no-scheme-url",
			wantErr: false,
		},
		{
			name:    "reject empty hostname",
			url:     "http:///path",
			wantErr: true,
			errMsg:  "no hostname",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateURL(tt.url)
			if tt.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.errMsg)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestValidateURL_Disabled(t *testing.T) {
	// Verify that disabling SSRF protection allows all URLs
	SetSSRFProtection(false)
	defer SetSSRFProtection(false) // restore the package default set by TestMain

	err := ValidateURL("http://127.0.0.1:8080/path")
	require.NoError(t, err)
}

// TestValidateURL_NonHTTPSentinelsPassThrough guards the "legacy" baseURL default (and the
// empty string) used by block/subtree validation: they have no http/https scheme, so
// ValidateURL must return nil and never reject them. Regression test for the early
// ValidateURL guards added to the peer-supplied baseURL entry points.
func TestValidateURL_NonHTTPSentinelsPassThrough(t *testing.T) {
	SetSSRFProtection(true)
	defer SetSSRFProtection(false)

	for _, s := range []string{"legacy", ""} {
		require.NoError(t, ValidateURL(s), "ValidateURL(%q) must pass through", s)
	}
}

func TestValidateURL_RejectsUserinfo(t *testing.T) {
	SetSSRFProtection(true)
	defer SetSSRFProtection(false)
	tests := []struct {
		name string
		url  string
	}{
		{"username only", "http://user@example.com/path"},
		{"username and password", "http://user:pass@example.com/path"},
		{"empty username with colon", "http://:secret@example.com/path"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateURL(tt.url)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "userinfo")
		})
	}
}

func TestDefaultSSRFDialPolicy(t *testing.T) {
	// The policy is a pure function; no SSRF toggle needed.
	// Link-local (incl. the metadata endpoint), loopback, unspecified and 0.0.0.0/8 are always blocked.
	blocked := []string{
		"127.0.0.1",
		"::1",
		"169.254.1.1",
		"169.254.169.254", // cloud metadata endpoint
		"fe80::1",
		"0.0.0.0",
		"::",
		"0.0.0.1",
		"0.255.255.255",
		"::ffff:0.0.0.1",
	}
	for _, ipStr := range blocked {
		t.Run("blocked_"+ipStr, func(t *testing.T) {
			ip := net.ParseIP(ipStr)
			require.NotNil(t, ip)
			assert.NotEmpty(t, DefaultSSRFDialPolicy(ip), "expected %s to be blocked", ipStr)
		})
	}

	// RFC1918 / ULA ranges are allowed when p2p_allow_private_ips is set: teranode peers,
	// k8s pods and private miner interconnects can all live on private networks. Refusal
	// with the setting off is covered by TestDefaultSSRFDialPolicy_PrivateNetworksFollowSetting.
	origAllowPrivate := SSRFAllowPrivateNetworks()
	SetSSRFAllowPrivateNetworks(true)
	defer SetSSRFAllowPrivateNetworks(origAllowPrivate)

	allowed := []string{
		"8.8.8.8",
		"1.1.1.1",
		"203.0.113.1",
		"2001:db8::1",
		"10.0.0.1",
		"10.255.255.255",
		"172.16.0.1",
		"172.31.255.255",
		"192.168.0.1",
		"192.168.255.255",
		"fc00::1",
	}
	for _, ipStr := range allowed {
		t.Run("allowed_"+ipStr, func(t *testing.T) {
			ip := net.ParseIP(ipStr)
			require.NotNil(t, ip)
			assert.Empty(t, DefaultSSRFDialPolicy(ip), "expected %s to be allowed", ipStr)
		})
	}
}

func TestSSRFDialContext_RejectsPrivateHostname(t *testing.T) {
	SetSSRFProtection(true)
	defer SetSSRFProtection(false)
	// ssrfDialContext resolves hostnames; loopback should be blocked.
	// We use "localhost" which always resolves to 127.0.0.1 / ::1.
	ctx := context.Background()
	_, err := ssrfDialContext(ctx, "tcp", "localhost:80")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "loopback address")
}

func TestSSRFDialContext_DisabledAllowsPrivate(t *testing.T) {
	SetSSRFProtection(false)
	defer SetSSRFProtection(false) // restore the package default set by TestMain

	// With protection disabled the dialer should attempt the connection normally.
	// Use a closed port so we get a connection-refused rather than hanging.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := ssrfDialContext(ctx, "tcp", "127.0.0.1:1")
	// Any error here is a real network error (connection refused), NOT our SSRF guard.
	if err != nil {
		assert.NotContains(t, err.Error(), "SSRF dial check")
	}
}

// TestSSRFDialContext_RejectsDNSRebinding reproduces the DNS-rebinding TOCTOU attack and
// proves the dial guard blocks it. A peer-controlled name "looks" public but resolves to a
// loopback or 0.0.0.0/8 address; the guard must reject the dial rather than connect to the
// internal target. We inject the resolver because the real attack relies on a hostile
// authoritative server we cannot stand up in a unit test.
func TestSSRFDialContext_RejectsDNSRebinding(t *testing.T) {
	SetSSRFProtection(true)
	defer SetSSRFProtection(false)

	// Both are refused even with private networks allowed.
	origAllowPrivate := SSRFAllowPrivateNetworks()
	SetSSRFAllowPrivateNetworks(true)
	defer SetSSRFAllowPrivateNetworks(origAllowPrivate)

	orig := ssrfLookupHost
	defer func() { ssrfLookupHost = orig }()

	for _, tc := range []struct{ resolved, reason string }{
		{"127.0.0.1", "loopback address"},
		{"0.0.0.1", "this-network address"},
	} {
		t.Run(tc.resolved, func(t *testing.T) {
			ssrfLookupHost = func(_ context.Context, host string) ([]string, error) {
				require.Equal(t, "evil.example.com", host)
				return []string{tc.resolved}, nil
			}

			// Bounded so an unrefused dial fails fast instead of waiting out the dialer's 30s.
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()

			_, err := ssrfDialContext(ctx, "tcp", "evil.example.com:80")
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.reason)
		})
	}
}

// TestSSRFDialContext_RejectsMixedPublicBlocked ensures a resolver answer mixing a public
// and a blocked (link-local metadata) address is rejected outright, so failover cannot
// smuggle in the internal IP.
func TestSSRFDialContext_RejectsMixedPublicBlocked(t *testing.T) {
	SetSSRFProtection(true)
	defer SetSSRFProtection(false)

	orig := ssrfLookupHost
	defer func() { ssrfLookupHost = orig }()
	ssrfLookupHost = func(_ context.Context, _ string) ([]string, error) {
		return []string{"8.8.8.8", "169.254.169.254"}, nil
	}

	_, err := ssrfDialContext(context.Background(), "tcp", "evil.example.com:80")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "link-local address")
}

// TestNewSSRFSafeDialContext_CustomPolicy proves a caller-supplied policy is enforced at
// resolution time, so a service can add ranges this package deliberately allows.
func TestNewSSRFSafeDialContext_CustomPolicy(t *testing.T) {
	SetSSRFProtection(true)
	defer SetSSRFProtection(false)

	orig := ssrfLookupHost
	defer func() { ssrfLookupHost = orig }()
	// A public-looking, peer-supplied name that resolves to an internal RFC1918 host.
	ssrfLookupHost = func(_ context.Context, _ string) ([]string, error) {
		return []string{"10.0.0.5"}, nil
	}

	strict := NewSSRFSafeDialContext(func(ip net.IP) string {
		if ip.IsPrivate() {
			return "private address"
		}
		return DefaultSSRFDialPolicy(ip)
	})

	_, err := strict(context.Background(), "tcp", "metadata.attacker.example:80")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "private address")

	// With private networks allowed the package default policy dials instead. Bound the
	// attempt: a dropped (rather than refused) RFC1918 packet would otherwise sit here for
	// the dialer's full 30s.
	origAllowPrivate := SSRFAllowPrivateNetworks()
	SetSSRFAllowPrivateNetworks(true)
	defer SetSSRFAllowPrivateNetworks(origAllowPrivate)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	conn, err := ssrfDialContext(ctx, "tcp", "metadata.attacker.example:1")
	if conn != nil {
		_ = conn.Close()
	}
	if err != nil {
		assert.NotContains(t, err.Error(), "SSRF dial check")
	}
}

// TestNewSSRFSafeDialContext_RespectsGlobalToggle keeps SetSSRFProtection(false) - used by
// test daemons talking to localhost nodes - effective for caller-supplied policies too.
func TestNewSSRFSafeDialContext_RespectsGlobalToggle(t *testing.T) {
	SetSSRFProtection(false)
	defer SetSSRFProtection(false)

	var policyCalls atomic.Int64

	dial := NewSSRFSafeDialContext(func(net.IP) string {
		policyCalls.Add(1)
		return "always blocked"
	})

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = listener.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	conn, err := dial(ctx, "tcp", listener.Addr().String())
	require.NoError(t, err, "with protection disabled the dial must go through")
	require.NotNil(t, conn)
	_ = conn.Close()
	require.Zero(t, policyCalls.Load(), "the policy must not even be consulted")
}

// TestNewSSRFSafeDialContext_PerAttemptBudget checks a blackholed first address cannot eat
// the caller's whole deadline: the reachable second address must still be tried. Dialing
// by validated IP loses net.Dialer's dual-stack fast fallback, so the budget split is what
// preserves multi-address failover under a short timeout (e.g. the 2s p2p health probe).
func TestNewSSRFSafeDialContext_PerAttemptBudget(t *testing.T) {
	SetSSRFProtection(true)
	defer SetSSRFProtection(false)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = listener.Close() }()

	_, port, err := net.SplitHostPort(listener.Addr().String())
	require.NoError(t, err)

	orig := ssrfLookupHost
	defer func() { ssrfLookupHost = orig }()
	// 203.0.113.1 is TEST-NET-3: routable-looking but unreachable, so the first attempt
	// hangs until its slice of the budget expires.
	ssrfLookupHost = func(_ context.Context, _ string) ([]string, error) {
		return []string{"203.0.113.1", "127.0.0.1"}, nil
	}

	dial := NewSSRFSafeDialContext(func(net.IP) string { return "" })

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	conn, err := dial(ctx, "tcp", "peer.example:"+port)
	require.NoError(t, err)
	require.NotNil(t, conn)
	_ = conn.Close()
}

// TestNewSSRFSafeHTTPClient_RedirectGuard covers the second hop: a peer-controlled server
// answering with a redirect must not be able to steer the request at an internal address or
// off http/https. Redirects to hostnames are caught by the dialer instead; this asserts the
// policy CheckRedirect applies, which stops the connection being attempted at all.
func TestNewSSRFSafeHTTPClient_RedirectGuard(t *testing.T) {
	SetSSRFProtection(true)
	defer SetSSRFProtection(false)

	client := NewSSRFSafeHTTPClient(2*time.Second, DefaultSSRFDialPolicy)

	redirectTo := func(t *testing.T, rawURL string, hops int) error {
		t.Helper()

		target, err := url.Parse(rawURL)
		require.NoError(t, err)

		via := make([]*http.Request, hops)
		for i := range via {
			via[i] = &http.Request{}
		}

		return client.CheckRedirect(&http.Request{URL: target}, via)
	}

	err := redirectTo(t, "http://169.254.169.254/latest/meta-data/", 1)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "link-local address")

	err = redirectTo(t, "http://127.0.0.1:8090/admin", 1)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "loopback address")

	err = redirectTo(t, "file:///etc/passwd", 1)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid scheme")

	err = redirectTo(t, "http://peer.example/api/v1", maxSSRFRedirects)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "redirects")

	require.NoError(t, redirectTo(t, "https://peer.example/api/v1", 1))
}

// TestNewSSRFSafeHTTPClient_RejectsInternalTargetEndToEnd drives a real request through the
// client to prove the transport is wired to the guard, not just that the guard exists.
func TestNewSSRFSafeHTTPClient_RejectsInternalTargetEndToEnd(t *testing.T) {
	SetSSRFProtection(true)
	defer SetSSRFProtection(false)

	var hits atomic.Int64

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	parsed, err := url.Parse(server.URL)
	require.NoError(t, err)

	_, port, err := net.SplitHostPort(parsed.Host)
	require.NoError(t, err)

	client := NewSSRFSafeHTTPClient(2*time.Second, DefaultSSRFDialPolicy)

	// A hostname whose resolved address is internal: refused after resolution.
	resp, err := client.Get("http://localhost:" + port + "/data")
	if resp != nil {
		_ = resp.Body.Close()
	}

	require.Error(t, err)
	assert.Contains(t, err.Error(), "loopback address")
	require.Zero(t, hits.Load(), "the request must not reach the internal target")
}

func TestHTTPClient_RejectsRedirectToLinkLocal(t *testing.T) {
	SetSSRFProtection(true)
	defer SetSSRFProtection(false)
	linkLocalURL := "http://169.254.169.254/latest/meta-data/"
	req := &http.Request{URL: func() *url.URL { u, _ := url.Parse(linkLocalURL); return u }()}
	err := httpClient.CheckRedirect(req, []*http.Request{{}})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "SSRF redirect check")
}

func TestHTTPClient_RedirectLimitEnforced(t *testing.T) {
	// Verify that CheckRedirect rejects chains longer than 10 hops.
	req := &http.Request{URL: func() *url.URL { u, _ := url.Parse("http://example.com/"); return u }()}
	via := make([]*http.Request, 10)
	err := httpClient.CheckRedirect(req, via)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "10 redirects")
}

// testRetryConfig is a fast retry config for tests: short delays, low attempt count.
var testRetryConfig = retryConfig{
	maxAttempts:  4,
	initialDelay: 10 * time.Millisecond,
	maxDelay:     50 * time.Millisecond,
}

func TestDoHTTPRequestBodyReaderWithRetry_SuccessOnFirstTry(t *testing.T) {
	var attempts int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&attempts, 1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("body"))
	}))
	defer server.Close()

	body, err := doHTTPRequestBodyReaderWithRetry(context.Background(), server.URL, testRetryConfig)
	require.NoError(t, err)
	defer body.Close()

	got, err := io.ReadAll(body)
	require.NoError(t, err)
	assert.Equal(t, "body", string(got))
	assert.Equal(t, int32(1), atomic.LoadInt32(&attempts), "should not retry on success")
}

func TestDoHTTPRequestBodyReaderWithRetry_RetriesOn503ThenSucceeds(t *testing.T) {
	var attempts int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&attempts, 1)
		if n < 3 {
			// First two attempts: 503
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("busy"))
			return
		}
		// Third attempt: success
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok-after-retry"))
	}))
	defer server.Close()

	body, err := doHTTPRequestBodyReaderWithRetry(context.Background(), server.URL, testRetryConfig)
	require.NoError(t, err)
	defer body.Close()

	got, err := io.ReadAll(body)
	require.NoError(t, err)
	assert.Equal(t, "ok-after-retry", string(got), "should return body from successful retry, not earlier 503 body")
	assert.Equal(t, int32(3), atomic.LoadInt32(&attempts), "exactly two retries before success")
}

func TestDoHTTPRequestBodyReaderWithRetry_ExhaustsAttemptsOnPersistent503(t *testing.T) {
	var attempts int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&attempts, 1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()

	body, err := doHTTPRequestBodyReaderWithRetry(context.Background(), server.URL, testRetryConfig)
	require.Error(t, err)
	assert.Nil(t, body)
	assert.True(t, errors.Is(err, errors.ErrServiceUnavailable),
		"final error must be ErrServiceUnavailable so callers can branch on it; got %T: %v", err, err)
	assert.Equal(t, int32(testRetryConfig.maxAttempts), atomic.LoadInt32(&attempts),
		"should have exactly maxAttempts attempts")
}

func TestDoHTTPRequestBodyReaderWithRetry_HonorsRetryAfter(t *testing.T) {
	var attempts int32
	const retryAfterSeconds = 1
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&attempts, 1)
		if n == 1 {
			w.Header().Set("Retry-After", "1") // 1 second per RFC 7231 delta-seconds
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer server.Close()

	// Tight initialDelay (10ms) so the only thing that can produce a >=1s wait is honoring Retry-After.
	cfg := retryConfig{maxAttempts: 4, initialDelay: 10 * time.Millisecond, maxDelay: 5 * time.Second}

	start := time.Now()
	body, err := doHTTPRequestBodyReaderWithRetry(context.Background(), server.URL, cfg)
	elapsed := time.Since(start)

	require.NoError(t, err)
	defer body.Close()
	assert.GreaterOrEqual(t, elapsed, time.Duration(retryAfterSeconds)*time.Second-100*time.Millisecond,
		"server's Retry-After=1 must be honored over the much smaller initialDelay")
	assert.Less(t, elapsed, 3*time.Second, "should not wait significantly longer than Retry-After")
}

func TestDoHTTPRequestBodyReaderWithRetry_NoRetryOnNon503(t *testing.T) {
	cases := []struct {
		name string
		code int
	}{
		{"500_internal_server_error", http.StatusInternalServerError},
		{"502_bad_gateway", http.StatusBadGateway},
		{"504_gateway_timeout", http.StatusGatewayTimeout},
		{"404_not_found", http.StatusNotFound},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var attempts int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				atomic.AddInt32(&attempts, 1)
				w.WriteHeader(tc.code)
			}))
			defer server.Close()

			_, err := doHTTPRequestBodyReaderWithRetry(context.Background(), server.URL, testRetryConfig)
			require.Error(t, err)
			assert.Equal(t, int32(1), atomic.LoadInt32(&attempts),
				"non-503 status %d must fail immediately, not retry", tc.code)
		})
	}
}

func TestDoHTTPRequestBodyReaderWithRetry_ContextCancelAbortsRetries(t *testing.T) {
	var attempts int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&attempts, 1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()

	// Generous per-attempt delay so the cancel must be the thing that ends the loop.
	cfg := retryConfig{maxAttempts: 6, initialDelay: 200 * time.Millisecond, maxDelay: time.Second}

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	_, err := doHTTPRequestBodyReaderWithRetry(ctx, server.URL, cfg)
	elapsed := time.Since(start)

	require.Error(t, err)
	assert.Less(t, elapsed, 500*time.Millisecond,
		"ctx cancel should short-circuit the retry loop well before exhausting attempts")
	// At least one attempt happened; we don't assert exactly because timing is racy.
	assert.GreaterOrEqual(t, atomic.LoadInt32(&attempts), int32(1))
	assert.LessOrEqual(t, atomic.LoadInt32(&attempts), int32(2),
		"should not fire all 6 attempts if cancelled at 50ms with 200ms+ backoffs")
}

// Requests rejected together must not retry together: the wait is jittered upwards, never
// below the server's Retry-After.
func TestDoHTTPRequestBodyReaderWithRetry_JittersRetryAfter(t *testing.T) {
	const retryAfter = time.Second

	var (
		mu    sync.Mutex
		times []time.Time
	)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Record only our GETs: anything else probing the loopback port must not skew the gaps.
		if r.Method != http.MethodGet {
			return
		}

		mu.Lock()
		times = append(times, time.Now())
		n := len(times)
		mu.Unlock()

		if n == 1 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	cfg := retryConfig{maxAttempts: 2, initialDelay: 10 * time.Millisecond, maxDelay: 5 * time.Second}

	body, err := doHTTPRequestBodyReaderWithRetry(context.Background(), server.URL, cfg)
	require.NoError(t, err)
	require.NoError(t, body.Close())

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, times, 2)

	gap := times[1].Sub(times[0])
	require.GreaterOrEqual(t, gap, retryAfter-50*time.Millisecond, "jitter must never undercut Retry-After")
	require.Less(t, gap, retryAfter+retryAfter/2+500*time.Millisecond, "jitter adds at most half")
}

// With a caller deadline the ladder stops at half of it rather than sleeping the deadline
// away, and reports the rejection, not a context error.
func TestDoHTTPRequestBodyReaderWithRetry_LadderSpendsAtMostHalfTheDeadline(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer server.Close()

	cfg := retryConfig{maxAttempts: 10, initialDelay: 100 * time.Millisecond, maxDelay: time.Second}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, err := doHTTPRequestBodyReaderWithRetry(ctx, server.URL, cfg)

	// Not asserted against a tighter wall-clock bound: when another test has installed a
	// signer, each retry also waits out the current second, which the budget does not count.
	require.Error(t, err)
	require.NoError(t, ctx.Err(), "the ladder must stop before the caller's deadline")
	require.True(t, errors.Is(err, errors.ErrServiceRateLimited), "got %T: %v", err, err)
	require.False(t, errors.IsContextError(err), "got %T: %v", err, err)
}

// A deadline that expires during an attempt that follows a rejection is reported as that
// rejection: the peer's rate limiting is what used the time up.
func TestDoHTTPRequestBodyReaderWithRetry_DeadlineAfterRejectionKeepsRejectionClass(t *testing.T) {
	var attempts int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Count only our GETs: anything else probing the loopback port must not skew the count.
		if r.Method != http.MethodGet {
			return
		}
		if atomic.AddInt32(&attempts, 1) == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		<-r.Context().Done()
	}))
	defer server.Close()

	cfg := retryConfig{maxAttempts: 4, initialDelay: 10 * time.Millisecond, maxDelay: 50 * time.Millisecond}

	// Long enough to outlast the up-to-1s wait for the next second that a signer, if another
	// test installed one, adds before the retry, so the deadline lands in the second attempt.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	_, err := doHTTPRequestBodyReaderWithRetry(ctx, server.URL, cfg)
	require.Error(t, err)
	require.Equal(t, int32(2), atomic.LoadInt32(&attempts))
	require.True(t, errors.Is(err, errors.ErrServiceRateLimited), "got %T: %v", err, err)
	require.False(t, errors.IsContextError(err), "got %T: %v", err, err)
	require.Contains(t, err.Error(), "still rejected after 1 attempts", "the attempt the deadline cut short got no answer and is not counted")
}

// A deadline with no rejection before it is an ordinary timeout and stays one.
func TestDoHTTPRequestBodyReaderWithRetry_DeadlineWithoutRejectionStaysContextError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	_, err := doHTTPRequestBodyReaderWithRetry(ctx, server.URL, testRetryConfig)
	require.Error(t, err)
	require.True(t, errors.IsContextError(err), "got %T: %v", err, err)
	require.False(t, errors.Is(err, errors.ErrServiceRateLimited), "got %T: %v", err, err)
	require.False(t, errors.Is(err, errors.ErrServiceUnavailable), "got %T: %v", err, err)
}

// A status the server did send is never relabelled: a 404 that follows a 429 stays a 404 even
// when the deadline has also passed by the time it is returned.
func TestDoHTTPRequestBodyReaderWithRetry_StatusAfterRejectionIsNotRelabelled(t *testing.T) {
	var attempts int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Count only our GETs: anything else probing the loopback port must not skew the count.
		if r.Method != http.MethodGet {
			return
		}
		if atomic.AddInt32(&attempts, 1) == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusNotFound)
		w.(http.Flusher).Flush()
		// Hold the error body open past the caller's deadline, so the deadline has expired
		// by the time the 404 is returned.
		<-r.Context().Done()
	}))
	defer server.Close()

	cfg := retryConfig{maxAttempts: 4, initialDelay: 10 * time.Millisecond, maxDelay: 50 * time.Millisecond}

	// Long enough to outlast a signer's wait for the next second, if another test left one
	// installed, so the 404 attempt is reached.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	_, err := doHTTPRequestBodyReaderWithRetry(ctx, server.URL, cfg)
	require.Error(t, err)
	require.Equal(t, int32(2), atomic.LoadInt32(&attempts))
	require.True(t, errors.Is(err, errors.ErrNotFound), "got %T: %v", err, err)
	require.False(t, errors.Is(err, errors.ErrServiceRateLimited), "got %T: %v", err, err)
}

func TestParseRetryAfter(t *testing.T) {
	cases := []struct {
		in   string
		want time.Duration
	}{
		{"", 0},
		{"0", 0},
		{"-1", 0},
		{"1", time.Second},
		{"30", 30 * time.Second},
		{"not-a-number", 0},
		// HTTP-date format must be treated as "no retry hint", not silently
		// reinterpreted. Same for any non-integer the server might emit.
		{"Wed, 21 Oct 2015 07:28:00 GMT", 0},
		{"1.5", 0}, // time.ParseDuration would have accepted "1.5s"
		{"1m", 0},  // and "1ms", "1h" etc — none are valid delta-seconds
		{" 5", 0},  // surrounding whitespace
	}
	for _, c := range cases {
		t.Run(c.in, func(t *testing.T) {
			assert.Equal(t, c.want, parseRetryAfter(c.in))
		})
	}
}

// TestDialAttemptContext_BudgetFloor pins the per-attempt budget arithmetic. An even split
// alone starves a well-behaved multi-address peer: with four addresses under the 2s probe
// timeout the first (usually working) one would get 500ms. The floor keeps failover bounded
// without penalising an address whose RTT is merely unremarkable.
func TestDialAttemptContext_BudgetFloor(t *testing.T) {
	t.Run("no deadline leaves the context unbounded", func(t *testing.T) {
		ctx, cancel := dialAttemptContext(context.Background(), 4)
		defer cancel()

		_, ok := ctx.Deadline()
		require.False(t, ok)
	})

	t.Run("single candidate gets the whole remaining budget", func(t *testing.T) {
		parent, cancelParent := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancelParent()

		ctx, cancel := dialAttemptContext(parent, 1)
		defer cancel()

		parentDeadline, _ := parent.Deadline()
		deadline, ok := ctx.Deadline()
		require.True(t, ok)
		require.WithinDuration(t, parentDeadline, deadline, 10*time.Millisecond)
	})

	t.Run("even share is floored, not honoured blindly", func(t *testing.T) {
		// 2s over 4 candidates would be 500ms; the floor is 500ms, so the share stands here.
		parent, cancelParent := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancelParent()

		ctx, cancel := dialAttemptContext(parent, 4)
		defer cancel()

		deadline, ok := ctx.Deadline()
		require.True(t, ok)
		require.InDelta(t, float64(500*time.Millisecond), float64(time.Until(deadline)), float64(50*time.Millisecond))
	})

	t.Run("a share below the floor is raised to it", func(t *testing.T) {
		// 1s over 8 candidates would be 125ms - too little for a working address.
		parent, cancelParent := context.WithTimeout(context.Background(), time.Second)
		defer cancelParent()

		ctx, cancel := dialAttemptContext(parent, 8)
		defer cancel()

		deadline, ok := ctx.Deadline()
		require.True(t, ok)
		require.Greater(t, time.Until(deadline), 400*time.Millisecond, "the floor must apply")
	})

	t.Run("the floor never exceeds what remains", func(t *testing.T) {
		// 200ms left, floor is 500ms: the attempt must not outlive the caller's deadline.
		parent, cancelParent := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancelParent()

		ctx, cancel := dialAttemptContext(parent, 4)
		defer cancel()

		parentDeadline, _ := parent.Deadline()
		deadline, ok := ctx.Deadline()
		require.True(t, ok)
		require.False(t, deadline.After(parentDeadline), "attempt deadline must not exceed the parent's")
	})
}

// TestSharedAndSafeClientsShareRedirectRule pins that the shared httpClient and the clients
// from NewSSRFSafeHTTPClient enforce the same redirect rule, so one threat has one check
// rather than two that can drift.
func TestSharedAndSafeClientsShareRedirectRule(t *testing.T) {
	SetSSRFProtection(true)
	defer SetSSRFProtection(false)

	safe := NewSSRFSafeHTTPClient(2*time.Second, DefaultSSRFDialPolicy)

	for _, target := range []string{
		"http://169.254.169.254/latest/meta-data/",
		"http://127.0.0.1:8090/admin",
		"file:///etc/passwd",
		"http://user:pass@peer.example/api/v1",
	} {
		t.Run(target, func(t *testing.T) {
			u, err := url.Parse(target)
			require.NoError(t, err)

			req := &http.Request{URL: u}
			sharedErr := httpClient.CheckRedirect(req, []*http.Request{{}})
			safeErr := safe.CheckRedirect(req, []*http.Request{{}})

			require.Error(t, sharedErr, "shared client must refuse %s", target)
			require.Error(t, safeErr, "SSRF-safe client must refuse %s", target)
			require.Equal(t, sharedErr.Error(), safeErr.Error(), "both clients must give the same reason")
		})
	}
}

// TestBuildHTTPErrorRedactsURLPassword covers the status-code error built for a
// non-OK response. That message is logged and forwarded, so a URL carrying a
// password must reach it masked, with or without a body, and when the body read
// fails.
func TestBuildHTTPErrorRedactsURLPassword(t *testing.T) {
	const password = "canary-http-error-password"

	rawURL := "http://teranode:" + password + "@blob.example:8080/subtree"

	bodies := map[string]func() io.ReadCloser{
		"no body":    func() io.ReadCloser { return nil },
		"short body": func() io.ReadCloser { return io.NopCloser(strings.NewReader("not found")) },
		"long body": func() io.ReadCloser {
			return io.NopCloser(strings.NewReader(strings.Repeat("x", 4*1024)))
		},
		"failed read": func() io.ReadCloser { return io.NopCloser(failingReader{}) },
	}

	for name, body := range bodies {
		t.Run(name, func(t *testing.T) {
			resp := &http.Response{StatusCode: http.StatusNotFound, Body: body()}

			err := buildHTTPError(resp, rawURL)
			require.Error(t, err)

			require.NotContains(t, err.Error(), password, "the URL password reached the error message")
			require.Contains(t, err.Error(), "teranode", "the username should survive redaction")
			require.Contains(t, err.Error(), "blob.example:8080", "the host should survive redaction")
		})
	}
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

// withCredentials rewrites a test server URL to carry userinfo, so the
// assertions below are about a URL that really holds a password rather than
// about a string that merely looks like one.
func withCredentials(t *testing.T, serverURL, password, path string) string {
	t.Helper()

	u, err := url.Parse(serverURL)
	require.NoError(t, err)

	u.User = url.UserPassword("teranode", password)
	u.Path = path

	return u.String()
}

// requireRedacted is the assertion every branch below shares: the password is
// gone, and enough of the URL survives that the operator can still tell which
// peer failed.
func requireRedacted(t *testing.T, err error, password, host string) {
	t.Helper()

	require.Error(t, err)
	require.NotContains(t, err.Error(), password, "the URL password reached the error message")
	require.Contains(t, err.Error(), "teranode", "the username should survive redaction")
	require.Contains(t, err.Error(), host, "the host should survive redaction")
}

// TestDoHTTPRequestRedactsURLPasswordOnEveryFailurePath covers the branches
// TestBuildHTTPErrorRedactsURLPassword does not reach: the body-read timeout,
// the body-read error, and the "returned HTML" rejection. Each formats the
// request URL into its message, so each is a place a store password can escape.
func TestDoHTTPRequestRedactsURLPasswordOnEveryFailurePath(t *testing.T) {
	const password = "canary-dohttp-password"

	t.Run("timed out while reading body", func(t *testing.T) {
		// Headers first, then a body that never arrives, so the failure lands
		// in the read select rather than in the request itself.
		release := make(chan struct{})
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", "64")
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
			<-release
		}))

		defer func() {
			close(release)
			server.Close()
		}()

		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()

		u, err := url.Parse(server.URL)
		require.NoError(t, err)

		_, err = DoHTTPRequest(ctx, withCredentials(t, server.URL, password, "/subtree"))
		requireRedacted(t, err, password, u.Host)
		require.Contains(t, err.Error(), "timed out while reading body")
	})

	t.Run("failed to read body", func(t *testing.T) {
		// Declaring more bytes than are written makes the server close the
		// connection short, so io.ReadAll fails with an unexpected EOF.
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", "1024")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("short"))
		}))
		defer server.Close()

		u, err := url.Parse(server.URL)
		require.NoError(t, err)

		_, err = DoHTTPRequest(context.Background(), withCredentials(t, server.URL, password, "/subtree"))
		requireRedacted(t, err, password, u.Host)
		require.Contains(t, err.Error(), "failed to read body")
	})

	t.Run("returned HTML", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("<html>nope</html>"))
		}))
		defer server.Close()

		u, err := url.Parse(server.URL)
		require.NoError(t, err)

		_, err = DoHTTPRequest(context.Background(), withCredentials(t, server.URL, password, "/subtree"))
		requireRedacted(t, err, password, u.Host)
		require.Contains(t, err.Error(), "returned HTML")
	})
}

// TestDoHTTPRequestBodyReaderWithRetryRedactsAndRendersFully covers the message
// built once the 503 ladder is exhausted. It carried three verbs and, after
// errors.New* took lastErr as the wrapped error, only two arguments, so it
// rendered "%!v(MISSING)" in production.
func TestDoHTTPRequestBodyReaderWithRetryRedactsAndRendersFully(t *testing.T) {
	const password = "canary-retry-password"

	var attempts atomic.Int32

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()

	u, err := url.Parse(server.URL)
	require.NoError(t, err)

	cfg := retryConfig{maxAttempts: 2, initialDelay: time.Millisecond, maxDelay: time.Millisecond}

	_, err = doHTTPRequestBodyReaderWithRetry(context.Background(), withCredentials(t, server.URL, password, "/subtree"), cfg)
	requireRedacted(t, err, password, u.Host)

	require.Equal(t, int32(2), attempts.Load(), "the ladder should have been exhausted")
	require.Contains(t, err.Error(), "still rejected after 2 attempts")
	require.NotContains(t, err.Error(), "MISSING", "the message is formatted with fewer arguments than verbs")
	require.NotContains(t, err.Error(), "%!", "the message renders a format verb literally")
}

// TestValidateURLRejectsUnparseableURLWithoutEchoingIt pins the last message in
// this file shaped like the leak the file was swept for: url.Parse embeds the
// string it was given verbatim in its error, so the reason is unwrapped from it
// rather than wrapped whole.
//
// No credential reaches this line today - callers pass peer base URLs, and the
// userinfo check a few lines below rejects the rest - so this is consistency
// with the rest of the file rather than a live exposure.
func TestValidateURLRejectsUnparseableURLWithoutEchoingIt(t *testing.T) {
	const password = "canary-validateurl-password"

	restore := SSRFProtectionEnabled()
	SetSSRFProtection(true)

	defer SetSSRFProtection(restore)

	// A space in the host is what makes url.Parse refuse it.
	err := ValidateURL("http://teranode:" + password + "@blob server:8080/subtree")
	require.Error(t, err)

	require.NotContains(t, err.Error(), password, "the URL password reached the error message")
	require.NotContains(t, err.Error(), "teranode:", "the URL userinfo reached the error message")

	require.Contains(t, err.Error(), "invalid URL")
	require.Contains(t, strings.ToLower(err.Error()), "invalid character",
		"expected the parse failure reason to survive, got: %v", err)
	require.NotContains(t, err.Error(), "%", "the message renders a format verb literally")

	// A raw "#" in the password ends the authority there, and url.Parse's own
	// reason quotes everything before it as an invalid port. The full password
	// is never in that reason, so the assertion is on the part that used to be.
	err = ValidateURL("http://teranode:canary-validate#url-password@blobserver:8080/subtree")
	require.Error(t, err)
	require.NotContains(t, err.Error(), "canary-validate", "the start of the URL password reached the error message")
	require.Contains(t, err.Error(), "invalid URL")
}

// TestDoLocalServiceHTTPRequestRejectsUnparseableURLWithoutEchoingIt covers the
// one request path that runs no ValidateURL before building the request, so the
// *url.Error from http.NewRequestWithContext is the first thing to see a bad URL.
// That error quotes the URL whole. The local service URLs come from this node's
// settings, where userinfo is a working credential.
func TestDoLocalServiceHTTPRequestRejectsUnparseableURLWithoutEchoingIt(t *testing.T) {
	// A space in the host is what makes url.Parse refuse it; the password is
	// intact in the string and in a leaking error.
	const password = "canary-localservice-password"

	_, err := DoLocalServiceHTTPRequestBodyReader(context.Background(), "http://teranode:"+password+"@asset server:8090/block")
	require.Error(t, err)
	require.NotContains(t, err.Error(), password, "the URL password reached the error message")
	require.NotContains(t, err.Error(), "teranode:", "the URL userinfo reached the error message")
	require.Contains(t, err.Error(), "failed to create http request")
	require.Contains(t, strings.ToLower(err.Error()), "invalid character",
		"expected the parse failure reason to survive, got: %v", err)

	// A raw "/" in the password ends the authority there, and net/url's own
	// reason quotes ":canary-local" as an invalid port.
	_, err = DoLocalServiceHTTPRequestBodyReader(context.Background(), "http://teranode:canary-local/url-password@asset:8090/block")
	require.Error(t, err)
	require.NotContains(t, err.Error(), "canary-local", "the start of the URL password reached the error message")
	require.NotContains(t, err.Error(), "url-password", "the URL reached the error message")
}

func TestBuildHTTPError_429MapsToRateLimited(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte("rate limit exceeded"))
	}))
	defer server.Close()

	_, err := DoHTTPRequestBodyReader(context.Background(), server.URL)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.ErrServiceRateLimited),
		"429 must classify as ErrServiceRateLimited so callers can back off; got %v", err)
	require.False(t, errors.Is(err, errors.ErrServiceUnavailable),
		"429 must NOT be ErrServiceUnavailable - that sentinel means a fault in this node's own stack")
	require.False(t, errors.IsTransientLocalError(err),
		"a peer rate-limiting us is not a transient LOCAL error; netsync peer-retention keys on this")
}

func TestDoHTTPRequestBodyReaderWithRetry_RetriesOn429ThenSucceeds(t *testing.T) {
	var attempts int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&attempts, 1)
		if n < 3 {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte("rate limit exceeded"))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok-after-429"))
	}))
	defer server.Close()

	body, err := doHTTPRequestBodyReaderWithRetry(context.Background(), server.URL, testRetryConfig)
	require.NoError(t, err)
	defer body.Close()

	got, err := io.ReadAll(body)
	require.NoError(t, err)
	require.Equal(t, "ok-after-429", string(got))
	require.Equal(t, int32(3), atomic.LoadInt32(&attempts), "exactly two retries before success")
}

func TestDoHTTPRequestBodyReaderWithRetry_ExhaustsAttemptsOnPersistent429(t *testing.T) {
	var attempts int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&attempts, 1)
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer server.Close()

	_, err := doHTTPRequestBodyReaderWithRetry(context.Background(), server.URL, testRetryConfig)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.ErrServiceRateLimited),
		"final error must stay ErrServiceRateLimited, not collapse to ErrServiceUnavailable; got %v", err)
	require.False(t, errors.IsTransientLocalError(err))
	require.Equal(t, int32(testRetryConfig.maxAttempts), atomic.LoadInt32(&attempts))
}

func TestDoHTTPRequestBodyReaderWithRetry_Honors429RetryAfter(t *testing.T) {
	var attempts int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&attempts, 1)
		if n == 1 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer server.Close()

	cfg := retryConfig{maxAttempts: 4, initialDelay: 10 * time.Millisecond, maxDelay: 5 * time.Second}

	start := time.Now()
	body, err := doHTTPRequestBodyReaderWithRetry(context.Background(), server.URL, cfg)
	elapsed := time.Since(start)

	require.NoError(t, err)
	defer body.Close()
	require.GreaterOrEqual(t, elapsed, time.Second-100*time.Millisecond,
		"Retry-After=1 on a 429 must be honored over the much smaller initialDelay")
	require.Less(t, elapsed, 3*time.Second)
}

func TestDoHTTPRequestBodyReaderWithRetry_ResendsPOSTBodyEachAttempt(t *testing.T) {
	var attempts int32
	bodies := make(chan string, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got, _ := io.ReadAll(r.Body)
		bodies <- string(got)

		if atomic.AddInt32(&attempts, 1) < 3 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}

		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer server.Close()

	body, err := doHTTPRequestBodyReaderWithRetry(context.Background(), server.URL, testRetryConfig, []byte("payload"))
	require.NoError(t, err)
	defer body.Close()

	close(bodies)

	seen := 0
	for b := range bodies {
		require.Equal(t, "payload", b, "the request body must be re-sent in full on every attempt")
		seen++
	}

	require.Equal(t, 3, seen)
}

// TestDoHTTPRequestBodyReaderWithRetry_ContentTypeOctetStreamOnEveryAttempt pins #829 on
// the retry path: a POST body sent through the retry helper must carry
// application/octet-stream, not application/json, on every attempt including after a
// 429/503 - a WAF in front of asset runs its JSON body parser on a application/json
// request and 400s on a binary payload like a packed txid batch.
func TestDoHTTPRequestBodyReaderWithRetry_ContentTypeOctetStreamOnEveryAttempt(t *testing.T) {
	var attempts int32
	contentTypes := make(chan string, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		contentTypes <- r.Header.Get("Content-Type")

		if atomic.AddInt32(&attempts, 1) < 3 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}

		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer server.Close()

	body, err := doHTTPRequestBodyReaderWithRetry(context.Background(), server.URL, testRetryConfig, []byte("payload"))
	require.NoError(t, err)
	defer body.Close()

	close(contentTypes)

	seen := 0
	for ct := range contentTypes {
		require.Equal(t, "application/octet-stream", ct)
		seen++
	}

	require.Equal(t, 3, seen)
}

// TestDoHTTPRequestBodyReaderWithRetry_SignsEveryAttempt pins the other half of the same
// defect: the retry path built its request without going through loadHTTPRequestSigner, so
// a signed catchup POST went out unsigned and an allowlisted peer dropped to the unverified
// rate tier.
func TestDoHTTPRequestBodyReaderWithRetry_SignsEveryAttempt(t *testing.T) {
	privKey, _, err := crypto.GenerateEd25519Key(rand.Reader)
	require.NoError(t, err)

	SetHTTPRequestSigner(NewEd25519RequestSigner(privKey))
	defer SetHTTPRequestSigner(NewEd25519RequestSigner(nil))

	var attempts int32
	type attemptAuth struct {
		signature string
		timestamp string
	}
	signatures := make(chan attemptAuth, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		signatures <- attemptAuth{
			signature: r.Header.Get("X-Peer-Signature"),
			timestamp: r.Header.Get("X-Peer-Timestamp"),
		}

		if atomic.AddInt32(&attempts, 1) < 3 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}

		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer server.Close()

	body, err := doHTTPRequestBodyReaderWithRetry(context.Background(), server.URL, testRetryConfig, []byte("payload"))
	require.NoError(t, err)
	defer body.Close()

	close(signatures)

	seenSignatures := make(map[string]struct{})
	seenTimestamps := make(map[string]struct{})
	seen := 0
	for a := range signatures {
		require.NotEmpty(t, a.signature, "every attempt must be signed")
		seenSignatures[a.signature] = struct{}{}
		seenTimestamps[a.timestamp] = struct{}{}
		seen++
	}

	require.Equal(t, 3, seen)
	// A retry sent in the same Unix second as the previous attempt would be
	// byte-identical (Ed25519 is deterministic, and the signed timestamp has
	// one-second resolution), so the receiver's replay cache would reject it.
	// Every retried attempt must therefore carry a distinct signed timestamp
	// (and therefore a distinct signature).
	require.Len(t, seenTimestamps, 3, "each retry must be signed with a distinct timestamp")
	require.Len(t, seenSignatures, 3, "each retry must produce a distinct signature")
}

// TestSignerSignsRequests pins which installed signers make the retry loop
// wait out the current second: only one that actually signs. A signer with
// no key installs cleanly but adds no signature, so there is nothing to
// replay and no reason to delay its retries.
func TestSignerSignsRequests(t *testing.T) {
	require.False(t, signerSignsRequests(nil))
	require.False(t, signerSignsRequests(NewEd25519RequestSigner(nil)))

	priv, _, err := crypto.GenerateEd25519Key(rand.Reader)
	require.NoError(t, err)
	require.True(t, signerSignsRequests(NewEd25519RequestSigner(priv)))
}

// TestWaitOutRetrySecondHonoursCancellationAndBackwardSteps pins two branches of
// the same-second wait: a previous second that is not behind the clock (the same
// second, or one ahead after a backwards clock step) makes it wait, and a
// cancelled context ends that wait with the context's error instead of sleeping.
func TestWaitOutRetrySecondHonoursCancellationAndBackwardSteps(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	start := time.Now()
	err := waitOutRetrySecond(ctx, time.Now().Unix()+1)
	require.ErrorIs(t, err, context.Canceled)
	require.Less(t, time.Since(start), 500*time.Millisecond, "a cancelled context must not sleep out the second")

	require.NoError(t, waitOutRetrySecond(context.Background(), time.Now().Unix()-5), "a second already behind the clock needs no wait")

	// A previous second far ahead of the clock (a large backwards step) is beyond
	// maxRetrySecondWait: nothing signed recently can collide, so don't sleep it out.
	start = time.Now()
	require.NoError(t, waitOutRetrySecond(context.Background(), time.Now().Unix()+5))
	require.Less(t, time.Since(start), 500*time.Millisecond, "a large backwards step must not be slept out")
}

// TestDoHTTPRequestBoundedWithRetry_RetriesOn429ThenSucceeds pins the bounded variant used by
// the GET /subtree fetches: a peer's 429 is retried instead of failing the subtree or block.
func TestDoHTTPRequestBoundedWithRetry_RetriesOn429ThenSucceeds(t *testing.T) {
	var attempts int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&attempts, 1) < 3 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok-after-429"))
	}))
	defer server.Close()

	got, err := doHTTPRequestBoundedWithRetry(context.Background(), server.URL, 1024, testRetryConfig)
	require.NoError(t, err)
	require.Equal(t, "ok-after-429", string(got))
	require.Equal(t, int32(3), atomic.LoadInt32(&attempts), "exactly two retries before success")
}

func TestDoHTTPRequestBoundedWithRetry_RetriesOn503ThenSucceeds(t *testing.T) {
	var attempts int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&attempts, 1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok-after-503"))
	}))
	defer server.Close()

	got, err := doHTTPRequestBoundedWithRetry(context.Background(), server.URL, 1024, testRetryConfig)
	require.NoError(t, err)
	require.Equal(t, "ok-after-503", string(got))
	require.Equal(t, int32(2), atomic.LoadInt32(&attempts))
}

func TestDoHTTPRequestBoundedWithRetry_ExhaustsAttemptsOnPersistent429(t *testing.T) {
	var attempts int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&attempts, 1)
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer server.Close()

	_, err := doHTTPRequestBoundedWithRetry(context.Background(), server.URL, 1024, testRetryConfig)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.ErrServiceRateLimited),
		"final error must stay ErrServiceRateLimited; got %v", err)
	require.Equal(t, int32(testRetryConfig.maxAttempts), atomic.LoadInt32(&attempts))
}

// TestDoHTTPRequestBoundedWithRetry_KeepsTheSizeBound — the bound applies to the body that is
// finally served, and an oversized body is not retried: it is the peer's answer, not a rejection.
func TestDoHTTPRequestBoundedWithRetry_KeepsTheSizeBound(t *testing.T) {
	var attempts int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&attempts, 1) == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(make([]byte, 65))
	}))
	defer server.Close()

	_, err := doHTTPRequestBoundedWithRetry(context.Background(), server.URL, 64, testRetryConfig)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.ErrExternal), "an over-cap body must fail as ErrExternal; got %v", err)
	require.Equal(t, int32(2), atomic.LoadInt32(&attempts), "the over-cap body must not be retried")
}

func TestDoHTTPRequestBoundedWithRetry_NoRetryOn404(t *testing.T) {
	var attempts int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&attempts, 1)
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	_, err := doHTTPRequestBoundedWithRetry(context.Background(), server.URL, 1024, testRetryConfig)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.ErrNotFound), "a 404 must keep its class; got %v", err)
	require.Equal(t, int32(1), atomic.LoadInt32(&attempts))
}

// TestDoHTTPRequestBoundedWithRetry_UsesTheRequestTimeoutPerAttempt — each attempt without a
// caller deadline gets the plain request timeout, as DoHTTPRequestBounded does, not the much
// longer streaming timeout the body-reader retry path uses.
func TestDoHTTPRequestBoundedWithRetry_UsesTheRequestTimeoutPerAttempt(t *testing.T) {
	prevRequest, prevStreaming := httpRequestTimeout, httpStreamingTimeout
	httpRequestTimeout, httpStreamingTimeout = 100, 60_000
	defer func() { httpRequestTimeout, httpStreamingTimeout = prevRequest, prevStreaming }()

	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer server.Close()
	defer close(release)

	start := time.Now()
	_, err := doHTTPRequestBoundedWithRetry(context.Background(), server.URL, 1024, testRetryConfig)
	require.Error(t, err)
	require.Less(t, time.Since(start), 5*time.Second, "the attempt must time out at the request timeout")
}

func TestDoLocalServiceHTTPRequestBodyReader_DoesNotFollowRedirects(t *testing.T) {
	var targetReceivedToken atomic.Bool

	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Teranode-Internal-Token") != "" {
			targetReceivedToken.Store(true)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	defer redirector.Close()

	_, err := DoLocalServiceHTTPRequestBodyReader(context.Background(), redirector.URL,
		map[string]string{"X-Teranode-Internal-Token": "secret"})

	require.Error(t, err, "the redirect response is not a 2xx, so the caller must see an error rather than the followed body")
	require.False(t, targetReceivedToken.Load(), "the internal token header must never reach the redirect target")
}

// TestDoLocalServiceHTTPRequestBodyReader_DoesNotSign pins that the node's libp2p identity
// signs only requests to peers. A read from this node's own services goes to an
// operator-configured address and gains nothing from a peer signature, so it must carry none
// of the X-Peer-* headers even while a signer is installed. The peer path is exercised
// against the same server as a control, so a signer that silently stopped signing cannot
// pass this test.
func TestDoLocalServiceHTTPRequestBodyReader_DoesNotSign(t *testing.T) {
	var sawSignature atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawSignature.Store(r.Header.Get("X-Peer-Signature") != "" || r.Header.Get("X-Peer-PubKey") != "")
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	origProtection := SSRFProtectionEnabled()
	origSigner := loadHTTPRequestSigner()

	t.Cleanup(func() {
		SetSSRFProtection(origProtection)

		if origSigner != nil {
			SetHTTPRequestSigner(origSigner)
			return
		}

		// atomic.Value cannot be reset to nil; a key-less signer signs nothing.
		SetHTTPRequestSigner(NewEd25519RequestSigner(nil))
	})

	// The peer-path control dials loopback, which SSRF protection refuses.
	SetSSRFProtection(false)

	privKey, _, err := crypto.GenerateEd25519Key(rand.Reader)
	require.NoError(t, err)

	SetHTTPRequestSigner(NewEd25519RequestSigner(privKey))

	peerReader, err := DoHTTPRequestBodyReader(context.Background(), srv.URL+"/peer")
	require.NoError(t, err)
	_, _ = io.ReadAll(peerReader)
	_ = peerReader.Close()
	require.True(t, sawSignature.Load(), "control: a peer fetch must be signed while the signer is installed")

	localReader, err := DoLocalServiceHTTPRequestBodyReader(context.Background(), srv.URL+"/local")
	require.NoError(t, err)
	_, _ = io.ReadAll(localReader)
	_ = localReader.Close()
	require.False(t, sawSignature.Load(), "a request to this node's own service must not carry the libp2p identity signature")
}
