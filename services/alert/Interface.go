package alert

import (
	"context"
	"time"
)

// AlertInfo is one stored alert, decoded for display.
type AlertInfo struct {
	ID             uint64 // stored row identifier; unique, unlike SequenceNumber
	SequenceNumber uint32
	Hash           string
	AlertType      uint32
	TypeName       string    // "informational", "freeze_utxo", ... or "unknown"
	Timestamp      time.Time // signed alert time; zero when the raw alert is not valid hex, is shorter than the header, or carries a time out of range
	ReceivedAt     time.Time // when this node stored the alert
	Processed      bool
	Summary        string
	Raw            string // hex
}

// AlertList is one page of stored alerts, newest first.
type AlertList struct {
	Alerts         []*AlertInfo
	Total          uint32
	LatestSequence uint32
}

// ClientI reads alerts from the alert service.
type ClientI interface {
	// ListAlerts returns up to limit alerts (0 = 100, capped at 1000), newest first, after skipping offset.
	ListAlerts(ctx context.Context, limit, offset uint32) (*AlertList, error)
}
