package httpimpl

import (
	"context"
	"math"
	"net/http"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/labstack/echo/v4"
)

// AlertResponse is one alert in the /alerts response.
//
// swagger:model AlertResponse
type AlertResponse struct {
	// ID identifies the stored row. Sequence numbers can repeat, so clients key rows by ID.
	ID             uint64 `json:"id"`
	SequenceNumber uint32 `json:"sequence_number"`
	Hash           string `json:"hash"`
	AlertType      uint32 `json:"alert_type"`
	// TypeName is "informational", "freeze_utxo", "unfreeze_utxo", "confiscate_utxo",
	// "ban_peer", "unban_peer", "invalidate_block", "set_keys" or "unknown".
	TypeName string `json:"type_name"`
	// Timestamp is the signed alert time; null when the stored raw alert is not valid hex, is shorter than the 20-byte header, or carries a time out of range.
	Timestamp  *time.Time `json:"timestamp"`
	ReceivedAt time.Time  `json:"received_at"`
	Processed  bool       `json:"processed"`
	Summary    string     `json:"summary"`
	Raw        string     `json:"raw"`
}

// AlertsResponse is one page of stored alerts, newest first.
//
// swagger:model AlertsResponse
type AlertsResponse struct {
	Alerts         []AlertResponse `json:"alerts"`
	Total          uint32          `json:"total"`
	LatestSequence uint32          `json:"latest_sequence"`
}

// GetAlerts returns the alerts the alert service has stored, newest first.
// Query parameters: limit (default 20, max 100) and offset.
func (h *HTTP) GetAlerts(c echo.Context) error {
	if h.alertClient == nil {
		return sendError(c, http.StatusServiceUnavailable, int32(errors.ERR_SERVICE_UNAVAILABLE),
			errors.NewServiceUnavailableError("alert service not configured"))
	}

	offset, limit, err := h.getLimitOffset(c)
	if err != nil {
		return err
	}

	// getLimitOffset caps limit at 100 but leaves offset unbounded above.
	if offset > math.MaxUint32 {
		offset = math.MaxUint32
	}

	ctx, cancel := context.WithTimeout(c.Request().Context(), 5*time.Second)
	defer cancel()

	list, err := h.alertClient.ListAlerts(ctx, uint32(limit), uint32(offset)) //nolint:gosec // both bounded above
	if err != nil {
		h.logger.Warnf("[GetAlerts] failed to list alerts: %v", err)

		return sendError(c, http.StatusServiceUnavailable, int32(errors.ERR_SERVICE_UNAVAILABLE),
			errors.NewServiceUnavailableError("alert service unavailable"))
	}

	resp := AlertsResponse{
		Alerts:         make([]AlertResponse, 0, len(list.Alerts)),
		Total:          list.Total,
		LatestSequence: list.LatestSequence,
	}

	for _, a := range list.Alerts {
		if a == nil {
			continue
		}

		r := AlertResponse{
			ID:             a.ID,
			SequenceNumber: a.SequenceNumber,
			Hash:           a.Hash,
			AlertType:      a.AlertType,
			TypeName:       a.TypeName,
			ReceivedAt:     a.ReceivedAt,
			Processed:      a.Processed,
			Summary:        a.Summary,
			Raw:            a.Raw,
		}

		if !a.Timestamp.IsZero() {
			ts := a.Timestamp
			r.Timestamp = &ts
		}

		resp.Alerts = append(resp.Alerts, r)
	}

	return c.JSON(http.StatusOK, resp)
}
