package client_test

import (
	"context"
	"net"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/uloydev/starlink-client/client"
	device "github.com/uloydev/starlink-client/pkg/spacex.com/api/device"
	spacexstatus "github.com/uloydev/starlink-client/pkg/spacex.com/api/status"
)

// fakeDish implements the Device service for tests.
type fakeDish struct {
	device.UnimplementedDeviceServer
	handle func(req *device.Request) (*device.Response, error)
}

func (f *fakeDish) Handle(_ context.Context, req *device.Request) (*device.Response, error) {
	return f.handle(req)
}

func (f *fakeDish) Stream(device.Device_StreamServer) error {
	return grpcstatus.Error(12, "unimplemented")
}

func newTestClient(t *testing.T, handler func(req *device.Request) (*device.Response, error)) *client.Client {
	t.Helper()
	lis := bufconn.Listen(1024 * 1024)
	srv := grpc.NewServer()
	device.RegisterDeviceServer(srv, &fakeDish{handle: handler})
	go func() {
		_ = srv.Serve(lis)
	}()
	t.Cleanup(srv.Stop)

	ctx := context.Background()
	c, err := client.Dial(ctx,
		client.WithAddr("passthrough:///bufnet"),
		client.WithDialOptions(grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return lis.Dial()
		}), grpc.WithTransportCredentials(insecure.NewCredentials())),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// echoHandler answers every request type with the matching response oneof,
// mirroring a real dish's Handle behavior.
func echoHandler(req *device.Request) (*device.Response, error) {
	resp := &device.Response{Id: req.GetId()}
	switch req.GetRequest().(type) {
	case *device.Request_GetNextId:
		resp.Response = &device.Response_GetNextId{GetNextId: &device.GetNextIdResponse{Id: 100, EpochId: 42}}
	case *device.Request_Authenticate:
		resp.Response = &device.Response_DishAuthenticate{DishAuthenticate: &device.DishAuthenticateResponse{}}
	case *device.Request_FactoryReset:
		resp.Response = &device.Response_FactoryReset{FactoryReset: &device.FactoryResetResponse{}}
	case *device.Request_GetDeviceInfo:
		resp.Response = &device.Response_GetDeviceInfo{GetDeviceInfo: &device.GetDeviceInfoResponse{
			DeviceInfo: &device.DeviceInfo{Id: "ut01000000-00000000-00000000", HardwareVersion: "rev3_proto2", SoftwareVersion: "2026.01.1"},
		}}
	case *device.Request_GetHistory:
		resp.Response = &device.Response_DishGetHistory{DishGetHistory: &device.DishGetHistoryResponse{Current: 1, Snr: []float32{8.5}}}
	case *device.Request_GetLog:
		resp.Response = &device.Response_GetLog{GetLog: &device.GetLogResponse{}}
	case *device.Request_GetNetworkInterfaces:
		resp.Response = &device.Response_GetNetworkInterfaces{GetNetworkInterfaces: &device.GetNetworkInterfacesResponse{}}
	case *device.Request_GetPing:
		resp.Response = &device.Response_GetPing{GetPing: &device.GetPingResponse{}}
	case *device.Request_PingHost:
		resp.Response = &device.Response_PingHost{PingHost: &device.PingHostResponse{}}
	case *device.Request_GetStatus:
		resp.Response = &device.Response_DishGetStatus{DishGetStatus: &device.DishGetStatusResponse{
			DeviceInfo:  &device.DeviceInfo{Id: "ut01000000-00000000-00000000", HardwareVersion: "rev3_proto2", SoftwareVersion: "2026.01.1"},
			DeviceState: &device.DeviceState{UptimeS: 3600},
			State:       device.DishState_CONNECTED,
			Snr:         9,
		}}
	case *device.Request_Reboot:
		resp.Response = &device.Response_Reboot{Reboot: &device.RebootResponse{}}
	case *device.Request_SetSku:
		resp.Response = &device.Response_SetSku{SetSku: &device.SetSkuResponse{}}
	case *device.Request_SetTrustedKeys:
		resp.Response = &device.Response_SetTrustedKeys{SetTrustedKeys: &device.SetTrustedKeysResponse{}}
	case *device.Request_SpeedTest:
		resp.Response = &device.Response_SpeedTest{SpeedTest: &device.SpeedTestResponse{DownloadBps: 120.5, UploadBps: 15.25, LatencyS: 0.031}}
	case *device.Request_Update:
		resp.Response = &device.Response_Update{Update: &device.UpdateResponse{}}
	case *device.Request_DishStow:
		resp.Response = &device.Response_DishStow{DishStow: &device.DishStowResponse{}}
	case *device.Request_TransceiverIfLoopbackTest:
		resp.Response = &device.Response_TransceiverIfLoopbackTest{TransceiverIfLoopbackTest: &device.TransceiverIFLoopbackTestResponse{}}
	case *device.Request_TransceiverGetStatus:
		resp.Response = &device.Response_TransceiverGetStatus{TransceiverGetStatus: &device.TransceiverGetStatusResponse{}}
	case *device.Request_WifiGetClients:
		resp.Response = &device.Response_WifiGetClients{WifiGetClients: &device.WifiGetClientsResponse{}}
	case *device.Request_WifiGetPingMetrics:
		resp.Response = &device.Response_WifiGetPingMetrics{WifiGetPingMetrics: &device.WifiGetPingMetricsResponse{}}
	case *device.Request_WifiSetConfig:
		resp.Response = &device.Response_WifiSetConfig{WifiSetConfig: &device.WifiSetConfigResponse{}}
	case *device.Request_WifiSetup:
		resp.Response = &device.Response_WifiSetup{WifiSetup: &device.WifiSetupResponse{}}
	}
	return resp, nil
}

func TestWrappers(t *testing.T) {
	ctx := context.Background()
	c := newTestClient(t, echoHandler)

	t.Run("GetNextID", func(t *testing.T) {
		v, err := c.GetNextID(ctx)
		require.NoError(t, err)
		require.Equal(t, uint64(100), v.GetId())
		require.Equal(t, uint64(42), v.GetEpochId())
	})
	t.Run("Authenticate", func(t *testing.T) {
		v, err := c.Authenticate(ctx, &device.AuthenticateRequest{})
		require.NoError(t, err)
		require.NotNil(t, v)
	})
	t.Run("FactoryReset", func(t *testing.T) {
		_, err := c.FactoryReset(ctx)
		require.NoError(t, err)
	})
	t.Run("GetDeviceInfo", func(t *testing.T) {
		v, err := c.GetDeviceInfo(ctx)
		require.NoError(t, err)
		require.Equal(t, "rev3_proto2", v.GetDeviceInfo().GetHardwareVersion())
	})
	t.Run("GetHistory", func(t *testing.T) {
		v, err := c.GetHistory(ctx)
		require.NoError(t, err)
		require.Equal(t, []float32{8.5}, v.GetSnr())
	})
	t.Run("GetLog", func(t *testing.T) {
		_, err := c.GetLog(ctx)
		require.NoError(t, err)
	})
	t.Run("GetNetworkInterfaces", func(t *testing.T) {
		_, err := c.GetNetworkInterfaces(ctx)
		require.NoError(t, err)
	})
	t.Run("GetPing", func(t *testing.T) {
		_, err := c.GetPing(ctx)
		require.NoError(t, err)
	})
	t.Run("PingHost", func(t *testing.T) {
		_, err := c.PingHost(ctx, "1.1.1.1")
		require.NoError(t, err)
	})
	t.Run("GetStatus", func(t *testing.T) {
		v, err := c.GetStatus(ctx)
		require.NoError(t, err)
		require.Equal(t, device.DishState_CONNECTED, v.GetState())
		require.Equal(t, uint64(3600), v.GetDeviceState().GetUptimeS())
	})
	t.Run("Reboot", func(t *testing.T) {
		_, err := c.Reboot(ctx)
		require.NoError(t, err)
	})
	t.Run("SetSku", func(t *testing.T) {
		_, err := c.SetSku(ctx, &device.SetSkuRequest{Sku: "ut01000000-00000000-00000000", CountryCode: "ID"})
		require.NoError(t, err)
	})
	t.Run("SetTrustedKeys", func(t *testing.T) {
		_, err := c.SetTrustedKeys(ctx, &device.SetTrustedKeysRequest{})
		require.NoError(t, err)
	})
	t.Run("SpeedTest", func(t *testing.T) {
		v, err := c.SpeedTest(ctx)
		require.NoError(t, err)
		require.InDelta(t, float32(120.5), v.GetDownloadBps(), 0.001)
	})
	t.Run("Update", func(t *testing.T) {
		_, err := c.Update(ctx)
		require.NoError(t, err)
	})
	t.Run("DishStow", func(t *testing.T) {
		_, err := c.DishStow(ctx, &device.DishStowRequest{})
		require.NoError(t, err)
	})
	t.Run("TransceiverIFLoopbackTest", func(t *testing.T) {
		_, err := c.TransceiverIFLoopbackTest(ctx, &device.TransceiverIFLoopbackTestRequest{EnableIfLoopback: true})
		require.NoError(t, err)
	})
	t.Run("TransceiverGetStatus", func(t *testing.T) {
		_, err := c.TransceiverGetStatus(ctx)
		require.NoError(t, err)
	})
	t.Run("WifiGetClients", func(t *testing.T) {
		_, err := c.WifiGetClients(ctx)
		require.NoError(t, err)
	})
	t.Run("WifiGetPingMetrics", func(t *testing.T) {
		_, err := c.WifiGetPingMetrics(ctx)
		require.NoError(t, err)
	})
	t.Run("WifiSetConfig", func(t *testing.T) {
		_, err := c.WifiSetConfig(ctx, &device.WifiSetConfigRequest{})
		require.NoError(t, err)
	})
	t.Run("WifiSetup", func(t *testing.T) {
		_, err := c.WifiSetup(ctx, &device.WifiSetupRequest{NetworkName: "starlink", NetworkPassword: "secret"})
		require.NoError(t, err)
	})
}

func TestHandleAssignsSequentialIDs(t *testing.T) {
	ctx := context.Background()
	ids := make(chan uint64, 4)
	c := newTestClient(t, func(req *device.Request) (*device.Response, error) {
		if req.GetGetNextId() != nil {
			return echoHandler(req)
		}
		ids <- req.GetId()
		return echoHandler(req)
	})

	_, err := c.GetStatus(ctx)
	require.NoError(t, err)
	_, err = c.GetStatus(ctx)
	require.NoError(t, err)
	_, err = c.GetStatus(ctx)
	require.NoError(t, err)

	require.Equal(t, uint64(101), <-ids)
	require.Equal(t, uint64(102), <-ids)
	require.Equal(t, uint64(103), <-ids)
}

func TestHandleDishStatusError(t *testing.T) {
	ctx := context.Background()
	c := newTestClient(t, func(req *device.Request) (*device.Response, error) {
		if req.GetGetNextId() != nil {
			return echoHandler(req)
		}
		return &device.Response{Status: &spacexstatus.Status{Code: 5, Message: "boom"}}, nil
	})

	_, err := c.GetStatus(ctx)
	require.Error(t, err)
	require.ErrorIs(t, err, client.ErrDish)
	var serr *client.StatusError
	require.ErrorAs(t, err, &serr)
	require.Equal(t, int32(5), serr.Code)
}

func TestGetStatusMissingResponse(t *testing.T) {
	ctx := context.Background()
	c := newTestClient(t, func(req *device.Request) (*device.Response, error) {
		if req.GetGetNextId() != nil {
			return echoHandler(req)
		}
		return &device.Response{}, nil
	})

	_, err := c.GetStatus(ctx)
	require.Error(t, err)
	require.NotErrorIs(t, err, client.ErrDish)
}

func TestHandleRPCError(t *testing.T) {
	ctx := context.Background()
	c := newTestClient(t, func(req *device.Request) (*device.Response, error) {
		if req.GetGetNextId() != nil {
			return echoHandler(req)
		}
		return nil, grpcstatus.Error(14, "dish gone")
	})

	_, err := c.GetStatus(ctx)
	require.Error(t, err)
	require.Contains(t, err.Error(), "dish gone")
}
