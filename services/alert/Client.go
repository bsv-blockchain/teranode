package alert

import (
	"context"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/alert/alert_api"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Client implements ClientI over the alert service's gRPC API.
type Client struct {
	client alert_api.AlertAPIClient
	conn   *grpc.ClientConn
	logger ulogger.Logger
}

// NewClient creates an alert client for alert_grpcAddress. The connection is made lazily on first use.
func NewClient(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings) (*Client, error) {
	address := tSettings.Alert.GRPCAddress
	if address == "" {
		return nil, errors.NewConfigurationError("no alert_grpcAddress setting found")
	}

	conn, err := util.GetGRPCClient(ctx, address, &util.ConnectionOptions{
		MaxRetries:   tSettings.GRPCMaxRetries,
		RetryBackoff: tSettings.GRPCRetryBackoff,
		CallerName:   "alert",
	}, tSettings)
	if err != nil {
		return nil, errors.NewServiceError("failed to init alert service connection", err)
	}

	return newClientFromConn(conn, logger), nil
}

func newClientFromConn(conn *grpc.ClientConn, logger ulogger.Logger) *Client {
	return &Client{
		client: alert_api.NewAlertAPIClient(conn),
		conn:   conn,
		logger: logger,
	}
}

// Close releases the gRPC connection owned by this client.
func (c *Client) Close() error {
	if c.conn != nil {
		return c.conn.Close()
	}

	return nil
}

// ListAlerts implements ClientI.
func (c *Client) ListAlerts(ctx context.Context, limit, offset uint32) (*AlertList, error) {
	resp, err := c.client.ListAlerts(ctx, &alert_api.ListAlertsRequest{Limit: limit, Offset: offset})
	if err != nil {
		return nil, unwrapAlertError(err)
	}

	return alertListFromProto(resp), nil
}

// unwrapAlertError restores the Teranode error a ListAlerts reply carries.
func unwrapAlertError(err error) error {
	// UnwrapGRPC can return a nil *Error (e.g. a status with details that don't
	// unmarshal to a TError); guard so a nil *Error is never boxed into a non-nil error.
	if unwrapped := errors.UnwrapGRPC(err); unwrapped != nil {
		return unwrapped
	}

	return err
}

// alertListFromProto converts a ListAlerts reply to native types.
func alertListFromProto(resp *alert_api.ListAlertsResponse) *AlertList {
	list := &AlertList{
		Alerts:         make([]*AlertInfo, 0, len(resp.GetAlerts())),
		Total:          resp.GetTotal(),
		LatestSequence: resp.GetLatestSequence(),
	}

	for _, a := range resp.GetAlerts() {
		list.Alerts = append(list.Alerts, &AlertInfo{
			ID:             a.GetId(),
			SequenceNumber: a.GetSequenceNumber(),
			Hash:           a.GetHash(),
			AlertType:      a.GetAlertType(),
			TypeName:       a.GetTypeName(),
			Timestamp:      protoTime(a.GetTimestamp()),
			ReceivedAt:     protoTime(a.GetReceivedAt()),
			Processed:      a.GetProcessed(),
			Summary:        a.GetSummary(),
			Raw:            a.GetRaw(),
		})
	}

	return list
}

// LatestAlertSequence returns the newest stored alert's sequence number; ok is false when no alert is stored.
// It asks for one alert so the reply stays small.
func (c *Client) LatestAlertSequence(ctx context.Context) (uint32, bool, error) {
	list, err := c.ListAlerts(ctx, 1, 0)
	if err != nil {
		return 0, false, err
	}

	// The genesis alert is sequence 0, so a zero LatestSequence alone does not mean "none".
	return list.LatestSequence, list.Total > 0, nil
}

// protoTime maps an unset timestamp to the zero time.
func protoTime(ts *timestamppb.Timestamp) time.Time {
	if ts == nil {
		return time.Time{}
	}

	return ts.AsTime()
}

var _ ClientI = (*Client)(nil)
