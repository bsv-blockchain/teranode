package alert

import (
	"context"
	"sync/atomic"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/alert/alert_api"
)

// LocalClient implements ClientI by calling an alert Server in the same process.
// It never goes through alert_grpcListenAddress, so when two nodes on one host
// share that port, the node that lost the bind cannot read the other node's alerts.
// It answers ServiceUnavailable until its Server has started.
type LocalClient struct {
	server atomic.Pointer[Server]
}

// NewLocalClient returns a LocalClient that is not yet bound to a Server. Pass it
// to the alert Server with SetLocalClient; the Server binds it once it can serve alerts.
func NewLocalClient() *LocalClient {
	return &LocalClient{}
}

// ListAlerts implements ClientI.
func (c *LocalClient) ListAlerts(ctx context.Context, limit, offset uint32) (*AlertList, error) {
	server := c.server.Load()
	if server == nil {
		return nil, errors.NewServiceUnavailableError("[Alert] alert service has not started")
	}

	resp, err := server.ListAlerts(ctx, &alert_api.ListAlertsRequest{Limit: limit, Offset: offset})
	if err != nil {
		return nil, unwrapAlertError(err)
	}

	return alertListFromProto(resp), nil
}

var _ ClientI = (*LocalClient)(nil)
