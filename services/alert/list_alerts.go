package alert

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"math"
	"strings"
	"time"

	"github.com/bsv-blockchain/go-alert-system/app/models"
	"github.com/bsv-blockchain/go-alert-system/app/models/model"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/alert/alert_api"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	defaultListAlertsLimit = 100
	maxListAlertsLimit     = 1000
	unknownAlertTypeName   = "unknown"
	genesisAlertSummary    = "Genesis alert"

	// alertHeaderLength is version(4) + sequence(4) + timestamp(8) + alert type(4)
	alertHeaderLength = 20
)

// alertTypeNames are the stable identifiers the dashboard switches on.
var alertTypeNames = map[models.AlertType]string{
	models.AlertTypeInformational:   "informational",
	models.AlertTypeFreezeUtxo:      "freeze_utxo",
	models.AlertTypeUnfreezeUtxo:    "unfreeze_utxo",
	models.AlertTypeConfiscateUtxo:  "confiscate_utxo",
	models.AlertTypeBanPeer:         "ban_peer",
	models.AlertTypeUnbanPeer:       "unban_peer",
	models.AlertTypeInvalidateBlock: "invalidate_block",
	models.AlertTypeSetKeys:         "set_keys",
}

// listAlertsLimit applies the default and the cap to a requested page size.
func listAlertsLimit(requested uint32) int {
	switch {
	case requested == 0:
		return defaultListAlertsLimit
	case requested > maxListAlertsLimit:
		return maxListAlertsLimit
	default:
		return int(requested)
	}
}

// ListAlerts returns the stored alerts, newest first, decoded for display.
func (s *Server) ListAlerts(ctx context.Context, req *alert_api.ListAlertsRequest) (*alert_api.ListAlertsResponse, error) {
	if s.appConfig == nil || s.appConfig.Services.Datastore == nil {
		return nil, errors.WrapGRPC(errors.NewServiceUnavailableError("[Alert] alert store is not loaded"))
	}

	stored, err := models.GetAllAlerts(ctx, nil, model.WithAllDependencies(s.appConfig))
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewStorageError("[Alert] error reading alerts", err))
	}

	resp := &alert_api.ListAlertsResponse{
		Alerts: []*alert_api.AlertInfo{},
		Total:  uint32(len(stored)), //nolint:gosec // alert count is far below MaxUint32
	}

	if len(stored) == 0 {
		return resp, nil
	}

	// GetAllAlerts orders by sequence ascending, so the newest is last.
	resp.LatestSequence = stored[len(stored)-1].SequenceNumber

	offset := uint64(req.GetOffset())
	if offset >= uint64(len(stored)) {
		return resp, nil
	}

	// Drop the newest offset alerts by slicing with uint64 indices, so no uint32 to int conversion is needed.
	remaining := stored[:uint64(len(stored))-offset]
	limit := listAlertsLimit(req.GetLimit())

	for i := len(remaining) - 1; i >= 0 && len(resp.Alerts) < limit; i-- {
		resp.Alerts = append(resp.Alerts, alertInfo(remaining[i]))
	}

	return resp, nil
}

// alertInfo decodes one stored alert. A row whose header fails to decode keeps its
// stored fields and is reported as type "unknown".
func alertInfo(m *models.AlertMessage) *alert_api.AlertInfo {
	// ReadRaw re-serialises into m.Raw, m.Hash and m.SequenceNumber, so copy the stored values first.
	info := &alert_api.AlertInfo{
		Id:             m.ID,
		SequenceNumber: m.SequenceNumber,
		Hash:           m.Hash,
		Raw:            m.Raw,
		Processed:      m.Processed,
		TypeName:       unknownAlertTypeName,
		ReceivedAt:     timestamppb.New(m.CreatedAt),
	}

	// The header is read directly because the genesis alert has no payload, and
	// ReadRaw rejects a message without one.
	raw, err := hex.DecodeString(m.Raw)
	if err != nil || len(raw) < alertHeaderLength {
		return info
	}

	alertType := models.AlertType(binary.LittleEndian.Uint32(raw[16:20]))
	info.AlertType = uint32(alertType)

	// A time past year 9999 is not a valid protobuf Timestamp and breaks JSON encoding downstream.
	if ts := binary.LittleEndian.Uint64(raw[8:16]); ts <= math.MaxInt64 {
		if signed := timestamppb.New(time.Unix(int64(ts), 0).UTC()); signed.CheckValid() == nil {
			info.Timestamp = signed
		}
	}

	if name, ok := alertTypeNames[alertType]; ok {
		info.TypeName = name
	}

	info.Summary = alertSummary(m)
	if info.Summary == "" && info.SequenceNumber == 0 {
		info.Summary = genesisAlertSummary
	}

	return info
}

// alertSummary returns the library's one-line description of the payload, or ""
// when the message or its payload cannot be read. A panic in a payload reader is contained here.
func alertSummary(m *models.AlertMessage) (summary string) {
	defer func() {
		if recover() != nil {
			summary = ""
		}
	}()

	if m.ReadRaw() != nil {
		return ""
	}

	msg := m.ProcessAlertMessage()
	if msg == nil || msg.Read(m.GetRawMessage()) != nil {
		return ""
	}

	// Protobuf rejects a string that is not valid UTF-8, and an informational
	// message's text is whatever bytes the alert carries, so one alert in a legacy
	// encoding would fail the whole page. The original bytes stay in Raw.
	return strings.ToValidUTF8(msg.MessageString(), "\uFFFD")
}
