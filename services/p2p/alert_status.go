package p2p

import (
	"context"
	"io"
	"time"
)

// alertStatusTimeout bounds one alert-sequence lookup. The lookup runs on its own
// goroutine, so a slow or absent alert service never delays a node_status publish.
var alertStatusTimeout = 3 * time.Second

// alertSequenceClient is the part of the alert service client P2P uses. It is
// declared here because services/alert imports this package.
type alertSequenceClient interface {
	// LatestAlertSequence returns the newest stored alert's sequence number; ok is false when no alert is stored.
	LatestAlertSequence(ctx context.Context) (sequence uint32, ok bool, err error)
}

// SetAlertClient makes node_status report the alert service's latest alert
// sequence. Call it before Start. Without it, node_status omits alert_sequence.
func (s *Server) SetAlertClient(client alertSequenceClient) {
	s.alertClient = client
}

// pollAlertSequence refreshes the cached alert sequence every publish interval
// until ctx ends. A failed lookup clears the cache, so node_status omits
// alert_sequence rather than advertise a value from an alert service that stopped.
func (s *Server) pollAlertSequence(ctx context.Context) {
	ticker := time.NewTicker(nodeStatusPublishInterval)
	defer ticker.Stop()

	available := true // so the first failure is logged

	for {
		available = s.refreshAlertSequence(ctx, available)

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// refreshAlertSequence runs one bounded lookup and returns whether it succeeded.
// It warns only when the alert service goes from available to unavailable, so a
// node that runs without one logs a single line instead of one per tick.
func (s *Server) refreshAlertSequence(ctx context.Context, wasAvailable bool) bool {
	lookupCtx, cancel := context.WithTimeout(ctx, alertStatusTimeout)
	defer cancel()

	sequence, ok, err := s.alertClient.LatestAlertSequence(lookupCtx)
	if err != nil {
		s.alertSequence.Store(nil)

		if ctx.Err() != nil {
			return wasAvailable
		}

		if wasAvailable {
			s.logger.Warnf("[pollAlertSequence] alert service unavailable, node_status will omit alert_sequence until it answers: %v", err)
		} else {
			s.logger.Debugf("[pollAlertSequence] alert service still unavailable: %v", err)
		}

		return false
	}

	if !wasAvailable {
		s.logger.Infof("[pollAlertSequence] alert service available again, latest alert sequence %d (stored=%t)", sequence, ok)
	}

	if !ok {
		s.alertSequence.Store(nil)
		return true
	}

	s.alertSequence.Store(&sequence)

	return true
}

// closeAlertClient releases the alert client's connection when it owns one.
func (s *Server) closeAlertClient() error {
	if closer, ok := s.alertClient.(io.Closer); ok {
		return closer.Close()
	}

	return nil
}
