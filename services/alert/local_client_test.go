package alert

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/stretchr/testify/require"
)

// TestLocalClient pins that in-process readers get ServiceUnavailable until the
// alert server binds the client, read that server's store once bound, and stop
// reading it when the server stops.
func TestLocalClient(t *testing.T) {
	ctx := context.Background()
	client := NewLocalClient()

	_, err := client.ListAlerts(ctx, 0, 0)
	require.True(t, errors.Is(err, errors.ErrServiceUnavailable), "got %v", err)

	server := seedListAlerts(t)
	server.SetLocalClient(client)
	server.bindLocalClient()

	list, err := client.ListAlerts(ctx, 2, 0)
	require.NoError(t, err)
	require.Equal(t, uint32(5), list.Total)
	require.Equal(t, uint32(4), list.LatestSequence)
	require.Len(t, list.Alerts, 2)
	require.Equal(t, uint32(4), list.Alerts[0].SequenceNumber)
	require.NotZero(t, list.Alerts[0].ID)

	server.unbindLocalClient()

	_, err = client.ListAlerts(ctx, 0, 0)
	require.True(t, errors.Is(err, errors.ErrServiceUnavailable), "got %v", err)
}
