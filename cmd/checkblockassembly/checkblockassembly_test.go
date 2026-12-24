package checkblockassembly

import (
	"context"
	"net"
	"testing"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockassembly/blockassembly_api"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// validateInputsServer answers CheckBlockAssemblyValidateInputs with err, or OK when err is nil.
type validateInputsServer struct {
	blockassembly_api.UnimplementedBlockAssemblyAPIServer
	err error
}

func (s *validateInputsServer) CheckBlockAssemblyValidateInputs(context.Context, *blockassembly_api.EmptyMessage) (*blockassembly_api.EmptyMessage, error) {
	return &blockassembly_api.EmptyMessage{}, s.err
}

// The command succeeds when block assembly answers OK, and a refusal keeps block assembly's reason.
func TestCheckBlockAssembly(t *testing.T) {
	tests := []struct {
		name      string
		serverErr error
	}{
		{name: "OK"},
		{name: "still loading", serverErr: errors.WrapGRPC(errors.NewServiceNotReadyError("loading"))},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)

			srv := grpc.NewServer()
			blockassembly_api.RegisterBlockAssemblyAPIServer(srv, &validateInputsServer{err: tc.serverErr})

			go func() { _ = srv.Serve(lis) }()

			t.Cleanup(srv.Stop)

			tSettings := test.CreateBaseTestSettings(t)
			tSettings.BlockAssembly.GRPCAddress = lis.Addr().String()

			err = CheckBlockAssembly(ulogger.TestLogger{}, tSettings)
			if tc.serverErr == nil {
				require.NoError(t, err)
				return
			}

			require.ErrorIs(t, err, errors.ErrProcessing)      // the command's own wrapper
			require.ErrorIs(t, err, errors.ErrServiceNotReady) // block assembly's reason
		})
	}
}
