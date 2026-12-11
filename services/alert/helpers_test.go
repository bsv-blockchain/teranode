package alert

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"net/url"
	"testing"

	"github.com/bsv-blockchain/go-alert-system/app/models"
	"github.com/bsv-blockchain/go-alert-system/app/models/model"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// loadTestServer loads the alert config for chainParams against the sqlite store in dataFolder.
func loadTestServer(t *testing.T, dataFolder string, chainParams *chaincfg.Params) *Server {
	t.Helper()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.ChainCfgParams = chainParams
	tSettings.DataFolder = dataFolder
	tSettings.Alert.GenesisKeys = nil
	tSettings.Alert.ProtocolID = ""
	tSettings.Alert.TopicName = ""
	tSettings.Alert.P2PPort = 8080
	tSettings.Alert.P2PPrivateKey = "test_private_key"

	storeURL, err := url.Parse("sqlite:///alert")
	require.NoError(t, err)

	tSettings.Alert.StoreURL = storeURL

	server := New(ulogger.TestLogger{}, tSettings, nil, nil, nil, nil, nil)
	require.NoError(t, server.loadConfig(context.Background(), models.BaseModels, true))
	t.Cleanup(func() { server.appConfig.CloseAll(context.Background()) })

	return server
}

// encodeTestAlert builds a raw alert with zeroed signatures; ReadRaw parses it without verifying them.
func encodeTestAlert(sequence uint32, timestamp uint64, alertType models.AlertType, payload []byte) string {
	raw := binary.LittleEndian.AppendUint32(nil, 1)
	raw = binary.LittleEndian.AppendUint32(raw, sequence)
	raw = binary.LittleEndian.AppendUint64(raw, timestamp)
	raw = binary.LittleEndian.AppendUint32(raw, uint32(alertType))
	raw = append(raw, payload...)
	raw = append(raw, make([]byte, models.RequiredSignatures*models.SignatureLength)...)

	return hex.EncodeToString(raw)
}

// saveTestAlert stores an alert row with the given raw hex, as the alert P2P sync would.
func saveTestAlert(t *testing.T, server *Server, sequence uint32, raw string) {
	t.Helper()

	alert := models.NewAlertMessage(model.WithAllDependencies(server.appConfig), model.New())
	alert.SequenceNumber = sequence
	alert.Hash = fmt.Sprintf("%064x", sequence)
	alert.Raw = raw
	alert.Processed = true
	require.NoError(t, alert.Save(context.Background()))
}

// informationalPayload encodes an informational alert's message (varint length + bytes).
func informationalPayload(message string) []byte {
	return append([]byte{byte(len(message))}, message...)
}
