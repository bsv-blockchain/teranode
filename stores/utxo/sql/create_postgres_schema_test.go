package sql

import (
	"database/sql"
	"testing"

	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/usql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCreatePostgresSchema_Success(t *testing.T) {
	// Create a mock database
	mockDB := CreateMockDBForSchema()
	defer mockDB.AssertExpectations(t)

	// Setup successful mock expectations for all DDL operations
	SetupCreatePostgresSchemaSuccessMocks(mockDB)

	// Wrap the mock in usql.DB
	udb := &usql.DB{DB: nil} // We'll override the methods with our mock

	// Call the function under test
	err := createPostgresSchemaWithMockDB(udb, mockDB)

	// Verify success
	assert.NoError(t, err)
}

// Each schema step that fails returns its own error and closes the database.
func TestCreatePostgresSchema_ErrorAtStep(t *testing.T) {
	tests := []struct {
		name    string
		step    int
		wantErr string
	}{
		{"TransactionsTable", 0, "could not create transactions table"},
		{"TransactionsHashIndex", 1, "could not create ux_transactions_hash index"},
		{"UnminedSinceIndex", 2, "could not create px_unmined_since_transactions index"},
		{"DeleteAtHeightIndex", 3, "could not create ux_transactions_delete_at_height index"},
		{"InputsTable", 4, "could not create inputs table"},
		{"InputsConstraintEnsure", 5, "could not ensure CASCADE foreign key on inputs table"},
		{"OutputsTable", 6, "could not create outputs table"},
		{"OutputsConstraintEnsure", 7, "could not ensure CASCADE foreign key on outputs table"},
		{"BlockIDsTable", 8, "could not create block_ids table"},
		{"BlockIDsColumnAdd", 9, "could not add new columns to block_ids table"},
		{"UnminedSinceColumnAdd", 10, "could not add unmined_since column to transactions table"},
		{"PreserveUntilColumnAdd", 11, "could not add preserve_until column to transactions table"},
		{"LanePositionColumnAdd", 12, "could not add lane_position column to transactions table"},
		{"SpendingHeightColumnAdd", 13, "could not add spending_height column to outputs table"},
		{"UnspendableColumnAdd", 14, "could not add unspendable column to outputs table"},
		{"PreserveUntilIndex", 15, "could not create px_transactions_preserve_until index"},
		{"BlockIDsConstraintEnsure", 16, "could not ensure CASCADE foreign key on block_ids table"},
		{"ConflictingChildrenTable", 17, "could not create conflicting_children table"},
		{"UnspentByParentIndex", 18, "could not create px_outputs_unspent_by_parent index"},
		{"ConflictIntentsTable", 19, "could not create conflict_intents table"},
		{"ConflictOwnerColumnAdd", 20, "could not add conflict_owner column to transactions table"},
		{"ConflictRecoveryColumnAdd", 21, "could not add recovery column to conflict_intents table"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockDB := CreateMockDBForSchema()
			defer mockDB.AssertExpectations(t)

			SetupCreatePostgresSchemaErrorMocks(mockDB, tt.step)

			err := createPostgresSchemaWithMockDB(&usql.DB{DB: nil}, mockDB)
			require.Error(t, err)
			require.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

// The ACTUAL solution to get coverage: Create a testable interface version
// and temporarily modify the original function to be testable

// Helper function that calls the ACTUAL extracted implementation
func createPostgresSchemaWithMockDB(_ *usql.DB, mockDB *MockDB) error {
	// Now we can call the actual implementation function with our mock!
	return createPostgresSchemaImpl(mockDB, ulogger.TestLogger{})
}

// createPostgresSchemaTestWrapper delegates to the real implementation.
func createPostgresSchemaTestWrapper(db interface {
	Exec(query string, args ...interface{}) (sql.Result, error)
	Close() error
}) error {
	return createPostgresSchemaImpl(db, ulogger.TestLogger{})
}

// Direct test of our wrapper function to show coverage
func TestCreatePostgresSchemaTestWrapper_Success(t *testing.T) {
	mockDB := CreateMockDBForSchema()
	defer mockDB.AssertExpectations(t)

	SetupCreatePostgresSchemaSuccessMocks(mockDB)

	err := createPostgresSchemaTestWrapper(mockDB)
	assert.NoError(t, err)
}

func TestCreatePostgresSchemaTestWrapper_Error(t *testing.T) {
	mockDB := CreateMockDBForSchema()
	defer mockDB.AssertExpectations(t)

	SetupCreatePostgresSchemaErrorMocks(mockDB, 0)

	err := createPostgresSchemaTestWrapper(mockDB)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "could not create transactions table")
}
