// Package client provides a high-level Go client for the Starlink dish
// gRPC Device service, on top of the generated bindings in pkg/spacex.com.
//
// The dish service has two RPCs: Handle (unary request/response) and
// Stream (bidirectional). Every operation — status, history, reboot, wifi —
// is a request type inside a Request message. This package wraps them so
// callers use GetStatus(ctx) instead of assembling oneofs by hand.
package client

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	device "github.com/uloydev/starlink-client/pkg/spacex.com/api/device"
)

// DefaultAddr is the fixed IP and port of the dish gRPC service.
const DefaultAddr = "192.168.100.1:9200"

// ErrDish is returned when the dish answers a request with a non-zero status.
var ErrDish = errors.New("dish returned error status")

// StatusError carries the dish-side status for a failed request.
type StatusError struct {
	Code    int32
	Message string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("dish status %d: %s", e.Code, e.Message)
}

// Client is a high-level client for the Starlink dish Device service.
// The zero value is not usable; create one with Dial.
type Client struct {
	dev  device.DeviceClient
	conn *grpc.ClientConn

	next   atomic.Uint64
	epoch  atomic.Uint64
	target atomic.Uint64
	idOnce sync.Once
	idErr  error
}

type options struct {
	addr     string
	dialOpts []grpc.DialOption
}

// Option configures a Client.
type Option func(*options)

// WithAddr overrides the dish address (default 192.168.100.1:9200).
func WithAddr(addr string) Option {
	return func(o *options) { o.addr = addr }
}

// WithDialOptions appends gRPC dial options, e.g. TLS credentials.
func WithDialOptions(opts ...grpc.DialOption) Option {
	return func(o *options) { o.dialOpts = append(o.dialOpts, opts...) }
}

// Dial connects to the dish and returns a Client. The connection is lazy:
// Dial succeeds even if the dish is unreachable; the first request fails.
// The dish speaks plaintext gRPC on its LAN segment, so TLS is off by
// default — tunnel the traffic yourself when going over a WAN.
func Dial(ctx context.Context, opts ...Option) (*Client, error) {
	o := options{
		addr:     DefaultAddr,
		dialOpts: []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())},
	}
	for _, opt := range opts {
		opt(&o)
	}
	conn, err := grpc.NewClient(o.addr, o.dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("dial dish %s: %w", o.addr, err)
	}
	return &Client{dev: device.NewDeviceClient(conn), conn: conn}, nil
}

// Close terminates the underlying connection.
func (c *Client) Close() error {
	if c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

// Stream returns the raw bidirectional stream for advanced use
// (event subscriptions, custom request interleaving).
func (c *Client) Stream(ctx context.Context) (device.Device_StreamClient, error) {
	return c.dev.Stream(ctx)
}

// Handle sends a raw Request and returns the raw Response. If the request
// carries no id, one is assigned from the client's id sequence.
// A non-zero response status yields the response alongside a StatusError.
func (c *Client) Handle(ctx context.Context, req *device.Request) (*device.Response, error) {
	if req.GetId() == 0 {
		if err := c.assignID(req); err != nil {
			return nil, err
		}
	}
	resp, err := c.dev.Handle(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("device handle: %w", err)
	}
	if st := resp.GetStatus(); st.GetCode() != 0 {
		return resp, fmt.Errorf("%w: %w", ErrDish, &StatusError{Code: st.GetCode(), Message: st.GetMessage()})
	}
	return resp, nil
}

// assignID seeds the id sequence from the dish on first use, then assigns
// monotonically increasing ids to requests without one.
func (c *Client) assignID(req *device.Request) error {
	c.idOnce.Do(func() {
		resp, err := c.dev.Handle(context.Background(), &device.Request{
			Request: &device.Request_GetNextId{GetNextId: &device.GetNextIdRequest{}},
		})
		if err != nil {
			c.idErr = fmt.Errorf("get next id: %w", err)
			return
		}
		n := resp.GetGetNextId()
		if n == nil {
			c.idErr = errors.New("get next id: dish returned no id")
			return
		}
		c.epoch.Store(n.GetEpochId())
		c.next.Store(n.GetId())
	})
	if c.idErr != nil {
		return c.idErr
	}
	req.EpochId = c.epoch.Load()
	req.Id = c.next.Add(1)
	return nil
}

// request sends a oneof request builder and extracts the named response
// oneof field. Used by all typed wrappers.
func request[T any](ctx context.Context, c *Client, build func() *device.Request, extract func(*device.Response) (T, error)) (T, error) {
	var zero T
	resp, err := c.Handle(ctx, build())
	if err != nil {
		return zero, err
	}
	return extract(resp)
}

// GetNextID returns the next id batch from the dish.
func (c *Client) GetNextID(ctx context.Context) (*device.GetNextIdResponse, error) {
	return request(ctx, c,
		func() *device.Request {
			return &device.Request{Request: &device.Request_GetNextId{GetNextId: &device.GetNextIdRequest{}}}
		},
		func(resp *device.Response) (*device.GetNextIdResponse, error) {
			if v := resp.GetGetNextId(); v != nil {
				return v, nil
			}
			return nil, errors.New("get next id: dish returned no response")
		})
}

// Authenticate performs the dish challenge/response handshake.
func (c *Client) Authenticate(ctx context.Context, in *device.AuthenticateRequest) (*device.DishAuthenticateResponse, error) {
	return request(ctx, c,
		func() *device.Request {
			return &device.Request{Request: &device.Request_Authenticate{Authenticate: in}}
		},
		func(resp *device.Response) (*device.DishAuthenticateResponse, error) {
			if v := resp.GetDishAuthenticate(); v != nil {
				return v, nil
			}
			return nil, errors.New("authenticate: dish returned no response")
		})
}

// FactoryReset requests a factory reset of the dish.
func (c *Client) FactoryReset(ctx context.Context) (*device.FactoryResetResponse, error) {
	return request(ctx, c,
		func() *device.Request {
			return &device.Request{Request: &device.Request_FactoryReset{FactoryReset: &device.FactoryResetRequest{}}}
		},
		func(resp *device.Response) (*device.FactoryResetResponse, error) {
			if v := resp.GetFactoryReset(); v != nil {
				return v, nil
			}
			return nil, errors.New("factory reset: dish returned no response")
		})
}

// GetDeviceInfo returns identifying information about the dish.
func (c *Client) GetDeviceInfo(ctx context.Context) (*device.GetDeviceInfoResponse, error) {
	return request(ctx, c,
		func() *device.Request {
			return &device.Request{Request: &device.Request_GetDeviceInfo{GetDeviceInfo: &device.GetDeviceInfoRequest{}}}
		},
		func(resp *device.Response) (*device.GetDeviceInfoResponse, error) {
			if v := resp.GetGetDeviceInfo(); v != nil {
				return v, nil
			}
			return nil, errors.New("get device info: dish returned no response")
		})
}

// GetHistory returns historical throughput, ping, and SNR samples.
func (c *Client) GetHistory(ctx context.Context) (*device.DishGetHistoryResponse, error) {
	return request(ctx, c,
		func() *device.Request {
			return &device.Request{Request: &device.Request_GetHistory{GetHistory: &device.GetHistoryRequest{}}}
		},
		func(resp *device.Response) (*device.DishGetHistoryResponse, error) {
			if v := resp.GetDishGetHistory(); v != nil {
				return v, nil
			}
			return nil, errors.New("get history: dish returned no response")
		})
}

// GetLog returns recent dish logs.
func (c *Client) GetLog(ctx context.Context) (*device.GetLogResponse, error) {
	return request(ctx, c,
		func() *device.Request {
			return &device.Request{Request: &device.Request_GetLog{GetLog: &device.GetLogRequest{}}}
		},
		func(resp *device.Response) (*device.GetLogResponse, error) {
			if v := resp.GetGetLog(); v != nil {
				return v, nil
			}
			return nil, errors.New("get log: dish returned no response")
		})
}

// GetNetworkInterfaces returns the dish network interfaces.
func (c *Client) GetNetworkInterfaces(ctx context.Context) (*device.GetNetworkInterfacesResponse, error) {
	return request(ctx, c,
		func() *device.Request {
			return &device.Request{Request: &device.Request_GetNetworkInterfaces{GetNetworkInterfaces: &device.GetNetworkInterfacesRequest{}}}
		},
		func(resp *device.Response) (*device.GetNetworkInterfacesResponse, error) {
			if v := resp.GetGetNetworkInterfaces(); v != nil {
				return v, nil
			}
			return nil, errors.New("get network interfaces: dish returned no response")
		})
}

// GetPing returns ping statistics toward the Starlink POP.
func (c *Client) GetPing(ctx context.Context) (*device.GetPingResponse, error) {
	return request(ctx, c,
		func() *device.Request {
			return &device.Request{Request: &device.Request_GetPing{GetPing: &device.GetPingRequest{}}}
		},
		func(resp *device.Response) (*device.GetPingResponse, error) {
			if v := resp.GetGetPing(); v != nil {
				return v, nil
			}
			return nil, errors.New("get ping: dish returned no response")
		})
}

// PingHost pings an arbitrary address from the dish.
func (c *Client) PingHost(ctx context.Context, address string) (*device.PingHostResponse, error) {
	return request(ctx, c,
		func() *device.Request {
			return &device.Request{Request: &device.Request_PingHost{PingHost: &device.PingHostRequest{Address: address}}}
		},
		func(resp *device.Response) (*device.PingHostResponse, error) {
			if v := resp.GetPingHost(); v != nil {
				return v, nil
			}
			return nil, errors.New("ping host: dish returned no response")
		})
}

// GetStatus returns the current dish status: state, SNR, throughput,
// latency, and obstruction statistics.
func (c *Client) GetStatus(ctx context.Context) (*device.DishGetStatusResponse, error) {
	return request(ctx, c,
		func() *device.Request {
			return &device.Request{Request: &device.Request_GetStatus{GetStatus: &device.GetStatusRequest{}}}
		},
		func(resp *device.Response) (*device.DishGetStatusResponse, error) {
			if v := resp.GetDishGetStatus(); v != nil {
				return v, nil
			}
			return nil, errors.New("get status: dish returned no response")
		})
}

// Reboot asks the dish to reboot.
func (c *Client) Reboot(ctx context.Context) (*device.RebootResponse, error) {
	return request(ctx, c,
		func() *device.Request {
			return &device.Request{Request: &device.Request_Reboot{Reboot: &device.RebootRequest{}}}
		},
		func(resp *device.Response) (*device.RebootResponse, error) {
			if v := resp.GetReboot(); v != nil {
				return v, nil
			}
			return nil, errors.New("reboot: dish returned no response")
		})
}

// SetSku sets the dish SKU and optional country code.
func (c *Client) SetSku(ctx context.Context, in *device.SetSkuRequest) (*device.SetSkuResponse, error) {
	return request(ctx, c,
		func() *device.Request { return &device.Request{Request: &device.Request_SetSku{SetSku: in}} },
		func(resp *device.Response) (*device.SetSkuResponse, error) {
			if v := resp.GetSetSku(); v != nil {
				return v, nil
			}
			return nil, errors.New("set sku: dish returned no response")
		})
}

// SetTrustedKeys replaces the dish's trusted signing keys.
func (c *Client) SetTrustedKeys(ctx context.Context, in *device.SetTrustedKeysRequest) (*device.SetTrustedKeysResponse, error) {
	return request(ctx, c,
		func() *device.Request {
			return &device.Request{Request: &device.Request_SetTrustedKeys{SetTrustedKeys: in}}
		},
		func(resp *device.Response) (*device.SetTrustedKeysResponse, error) {
			if v := resp.GetSetTrustedKeys(); v != nil {
				return v, nil
			}
			return nil, errors.New("set trusted keys: dish returned no response")
		})
}

// SpeedTest runs a dish-side speed test.
func (c *Client) SpeedTest(ctx context.Context) (*device.SpeedTestResponse, error) {
	return request(ctx, c,
		func() *device.Request {
			return &device.Request{Request: &device.Request_SpeedTest{SpeedTest: &device.SpeedTestRequest{}}}
		},
		func(resp *device.Response) (*device.SpeedTestResponse, error) {
			if v := resp.GetSpeedTest(); v != nil {
				return v, nil
			}
			return nil, errors.New("speed test: dish returned no response")
		})
}

// Update asks the dish to check for and apply firmware updates.
func (c *Client) Update(ctx context.Context) (*device.UpdateResponse, error) {
	return request(ctx, c,
		func() *device.Request {
			return &device.Request{Request: &device.Request_Update{Update: &device.UpdateRequest{}}}
		},
		func(resp *device.Response) (*device.UpdateResponse, error) {
			if v := resp.GetUpdate(); v != nil {
				return v, nil
			}
			return nil, errors.New("update: dish returned no response")
		})
}

// DishStow stows (or unstows) the dish.
func (c *Client) DishStow(ctx context.Context, in *device.DishStowRequest) (*device.DishStowResponse, error) {
	return request(ctx, c,
		func() *device.Request { return &device.Request{Request: &device.Request_DishStow{DishStow: in}} },
		func(resp *device.Response) (*device.DishStowResponse, error) {
			if v := resp.GetDishStow(); v != nil {
				return v, nil
			}
			return nil, errors.New("dish stow: dish returned no response")
		})
}

// TransceiverIFLoopbackTest toggles the transceiver IF loopback test mode.
func (c *Client) TransceiverIFLoopbackTest(ctx context.Context, in *device.TransceiverIFLoopbackTestRequest) (*device.TransceiverIFLoopbackTestResponse, error) {
	return request(ctx, c,
		func() *device.Request {
			return &device.Request{Request: &device.Request_TransceiverIfLoopbackTest{TransceiverIfLoopbackTest: in}}
		},
		func(resp *device.Response) (*device.TransceiverIFLoopbackTestResponse, error) {
			if v := resp.GetTransceiverIfLoopbackTest(); v != nil {
				return v, nil
			}
			return nil, errors.New("transceiver loopback test: dish returned no response")
		})
}

// TransceiverGetStatus returns transceiver hardware status.
func (c *Client) TransceiverGetStatus(ctx context.Context) (*device.TransceiverGetStatusResponse, error) {
	return request(ctx, c,
		func() *device.Request {
			return &device.Request{Request: &device.Request_TransceiverGetStatus{TransceiverGetStatus: &device.TransceiverGetStatusRequest{}}}
		},
		func(resp *device.Response) (*device.TransceiverGetStatusResponse, error) {
			if v := resp.GetTransceiverGetStatus(); v != nil {
				return v, nil
			}
			return nil, errors.New("transceiver get status: dish returned no response")
		})
}

// WifiGetClients returns clients connected to the dish wifi.
func (c *Client) WifiGetClients(ctx context.Context) (*device.WifiGetClientsResponse, error) {
	return request(ctx, c,
		func() *device.Request {
			return &device.Request{Request: &device.Request_WifiGetClients{WifiGetClients: &device.WifiGetClientsRequest{}}}
		},
		func(resp *device.Response) (*device.WifiGetClientsResponse, error) {
			if v := resp.GetWifiGetClients(); v != nil {
				return v, nil
			}
			return nil, errors.New("wifi get clients: dish returned no response")
		})
}

// WifiGetPingMetrics returns wifi ping metrics.
func (c *Client) WifiGetPingMetrics(ctx context.Context) (*device.WifiGetPingMetricsResponse, error) {
	return request(ctx, c,
		func() *device.Request {
			return &device.Request{Request: &device.Request_WifiGetPingMetrics{WifiGetPingMetrics: &device.WifiGetPingMetricsRequest{}}}
		},
		func(resp *device.Response) (*device.WifiGetPingMetricsResponse, error) {
			if v := resp.GetWifiGetPingMetrics(); v != nil {
				return v, nil
			}
			return nil, errors.New("wifi get ping metrics: dish returned no response")
		})
}

// WifiSetConfig applies a wifi configuration.
func (c *Client) WifiSetConfig(ctx context.Context, in *device.WifiSetConfigRequest) (*device.WifiSetConfigResponse, error) {
	return request(ctx, c,
		func() *device.Request {
			return &device.Request{Request: &device.Request_WifiSetConfig{WifiSetConfig: in}}
		},
		func(resp *device.Response) (*device.WifiSetConfigResponse, error) {
			if v := resp.GetWifiSetConfig(); v != nil {
				return v, nil
			}
			return nil, errors.New("wifi set config: dish returned no response")
		})
}

// WifiSetup runs the dish wifi setup flow.
func (c *Client) WifiSetup(ctx context.Context, in *device.WifiSetupRequest) (*device.WifiSetupResponse, error) {
	return request(ctx, c,
		func() *device.Request { return &device.Request{Request: &device.Request_WifiSetup{WifiSetup: in}} },
		func(resp *device.Response) (*device.WifiSetupResponse, error) {
			if v := resp.GetWifiSetup(); v != nil {
				return v, nil
			}
			return nil, errors.New("wifi setup: dish returned no response")
		})
}
