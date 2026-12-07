package blockassemblyutil

import (
	"context"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
)

// TestWaitForBlockAssemblyReady tests the WaitForBlockAssemblyReady function
func TestWaitForBlockAssemblyReady(t *testing.T) {
	tests := []struct {
		name            string
		blockHeight     uint32
		blockHash       string
		maxBlocksBehind int
		setupMock       func(*blockassembly.Mock)
		expectedError   bool
		errorContains   string
	}{
		{
			name:            "block assembly is ready",
			blockHeight:     100,
			blockHash:       "test-hash",
			maxBlocksBehind: 10,
			setupMock: func(m *blockassembly.Mock) {
				m.On("GetBlockAssemblyProcessedBlock", mock.Anything).Return(
					blockassembly.ProcessedBlock{Height: 100},
					nil,
				).Once()
			},
			expectedError: false,
		},
		{
			name:            "block assembly is ready with max blocks behind",
			blockHeight:     100,
			blockHash:       "test-hash",
			maxBlocksBehind: 10,
			setupMock: func(m *blockassembly.Mock) {
				m.On("GetBlockAssemblyProcessedBlock", mock.Anything).Return(
					blockassembly.ProcessedBlock{Height: 99},
					nil,
				).Once()
			},
			expectedError: false,
		},
		{
			name:            "block assembly catches up after retries",
			blockHeight:     100,
			blockHash:       "test-hash",
			maxBlocksBehind: 10,
			setupMock: func(m *blockassembly.Mock) {
				// First call - behind (CurrentHeight: 88 + maxBlocksBehind: 10 = 98, which is < 100)
				m.On("GetBlockAssemblyProcessedBlock", mock.Anything).Return(
					blockassembly.ProcessedBlock{Height: 88},
					nil,
				).Once()
				// Second call - still behind
				m.On("GetBlockAssemblyProcessedBlock", mock.Anything).Return(
					blockassembly.ProcessedBlock{Height: 88},
					nil,
				).Once()
				// Third call - caught up (88 + 10 = 98, still behind, so need 90+)
				m.On("GetBlockAssemblyProcessedBlock", mock.Anything).Return(
					blockassembly.ProcessedBlock{Height: 90},
					nil,
				).Once()
			},
			expectedError: false,
		},
		{
			name:            "block assembly is persistently behind",
			blockHeight:     100,
			blockHash:       "test-hash",
			maxBlocksBehind: 10,
			setupMock: func(m *blockassembly.Mock) {
				// Always return behind height (CurrentHeight: 88 + maxBlocksBehind: 10 = 98, which is < 100)
				m.On("GetBlockAssemblyProcessedBlock", mock.Anything).Return(
					blockassembly.ProcessedBlock{Height: 88},
					nil,
				)
			},
			expectedError: true,
			errorContains: "block assembly is behind",
		},
		{
			name:            "block assembly client error",
			blockHeight:     100,
			blockHash:       "test-hash",
			maxBlocksBehind: 10,
			setupMock: func(m *blockassembly.Mock) {
				m.On("GetBlockAssemblyProcessedBlock", mock.Anything).Return(
					blockassembly.ProcessedBlock{},
					errors.NewServiceError("connection failed"),
				)
			},
			expectedError: true,
			errorContains: "failed to get block assembly height",
		},
		{
			name:            "block assembly exactly maxBlocksBehind behind is ready",
			blockHeight:     100,
			blockHash:       "test-hash",
			maxBlocksBehind: 10,
			setupMock: func(m *blockassembly.Mock) {
				m.On("GetBlockAssemblyProcessedBlock", mock.Anything).Return(blockassembly.ProcessedBlock{Height: 90}, nil).Once()
			},
			expectedError: false,
		},
		{
			name:            "block assembly one past maxBlocksBehind is refused",
			blockHeight:     100,
			blockHash:       "test-hash",
			maxBlocksBehind: 10,
			setupMock: func(m *blockassembly.Mock) {
				m.On("GetBlockAssemblyProcessedBlock", mock.Anything).Return(blockassembly.ProcessedBlock{Height: 89}, nil)
			},
			expectedError: true,
			errorContains: "block assembly is behind",
		},
		{
			name:            "zero maxBlocksBehind allows block assembly's own height",
			blockHeight:     100,
			blockHash:       "test-hash",
			maxBlocksBehind: 0,
			setupMock: func(m *blockassembly.Mock) {
				m.On("GetBlockAssemblyProcessedBlock", mock.Anything).Return(blockassembly.ProcessedBlock{Height: 100}, nil).Once()
			},
			expectedError: false,
		},
		{
			name:            "zero maxBlocksBehind refuses the next block",
			blockHeight:     101,
			blockHash:       "test-hash",
			maxBlocksBehind: 0,
			setupMock: func(m *blockassembly.Mock) {
				m.On("GetBlockAssemblyProcessedBlock", mock.Anything).Return(blockassembly.ProcessedBlock{Height: 100}, nil)
			},
			expectedError: true,
			errorContains: "block assembly is behind",
		},
		{
			name:            "nil block assembly client",
			blockHeight:     100,
			blockHash:       "test-hash",
			maxBlocksBehind: 10,
			setupMock:       func(m *blockassembly.Mock) {},
			expectedError:   false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// The mock registers only GetBlockAssemblyProcessedBlock, so a wait that went back
			// to GetBlockAssemblyState, which queues on block assembly's main loop, panics here.
			var mockClient blockassembly.ClientI
			if tt.name != "nil block assembly client" {
				mockClientImpl := &blockassembly.Mock{}
				tt.setupMock(mockClientImpl)
				mockClient = mockClientImpl
			}

			// Use a short timeout for tests to avoid waiting too long
			// The actual retry will be limited by the retry count (20)
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()

			logger := ulogger.TestLogger{}

			err := WaitForBlockAssemblyReady(
				ctx,
				logger,
				mockClient,
				tt.blockHeight,
				tt.maxBlocksBehind,
			)

			if tt.expectedError {
				assert.Error(t, err)
				if tt.errorContains != "" {
					// The error could be either the expected error or context timeout
					// due to aggressive retry configuration
					if err.Error() != "context deadline exceeded" {
						assert.Contains(t, err.Error(), tt.errorContains)
					}
				}
			} else {
				assert.NoError(t, err)
			}

			// Verify all expectations were met
			if mockClientImpl, ok := mockClient.(*blockassembly.Mock); ok && mockClientImpl != nil {
				mockClientImpl.AssertExpectations(t)
			}
		})
	}
}

// TestWaitForBlockAssemblyReady_ContextCancellation tests that the function respects context cancellation
func TestWaitForBlockAssemblyReadyContextCancellation(t *testing.T) {
	mockClient := &blockassembly.Mock{}

	// Make block assembly always behind (CurrentHeight: 88 + maxBlocksBehind: 10 = 98, which is < 100)
	mockClient.On("GetBlockAssemblyProcessedBlock", mock.Anything).Return(
		blockassembly.ProcessedBlock{Height: 88},
		nil,
	)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	logger := ulogger.TestLogger{}

	err := WaitForBlockAssemblyReady(
		ctx,
		logger,
		mockClient,
		100,
		10, // maxBlocksBehind
	)

	assert.Error(t, err)
	// The error message might vary, but it should indicate timeout/cancellation
	assert.True(t,
		errors.Is(err, context.DeadlineExceeded) ||
			errors.Is(err, context.Canceled) ||
			errors.Is(err, errors.ErrContextCanceled),
	)
}
