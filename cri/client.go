package cri

import (
	"context"
	"fmt"
	"path"
	"strings"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

// client is the connection to the runtime, shared by the actors: they make
// their calls in goroutines, straight on it. It also keeps what the runtime
// actor last learned of the runtime, and counts the calls for radar.
type client struct {
	conn    *grpc.ClientConn
	runtime runtimeapi.RuntimeServiceClient
	images  runtimeapi.ImageServiceClient

	mu   sync.Mutex
	info RuntimeInfo
	// users counts the actors using the connection; it is closed once the
	// supervisor stops and the last of them is done.
	users   int
	closing bool
	// spdyOnly is set once the runtime's streaming server refused
	// websocket.
	spdyOnly bool
	// calls counts the runtime calls by method and result.
	calls map[[2]string]float64
}

// maxMessage bounds a message from the runtime: a list of every container
// or image can be long.
const maxMessage = 64 << 20

func newClient(endpoint string) (*client, error) {
	target := endpoint
	if strings.HasPrefix(target, "/") {
		target = "unix://" + target
	}
	c := &client{calls: map[[2]string]float64{}}
	conn, err := grpc.NewClient(target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxMessage)),
		grpc.WithUnaryInterceptor(c.countUnary),
		grpc.WithStreamInterceptor(c.countStream))
	if err != nil {
		return nil, fmt.Errorf("cri: runtime %s: %w", endpoint, err)
	}
	c.conn = conn
	c.runtime = runtimeapi.NewRuntimeServiceClient(conn)
	c.images = runtimeapi.NewImageServiceClient(conn)
	c.info = RuntimeInfo{Endpoint: endpoint, Error: errNotProbed}
	return c, nil
}

// errNotProbed is the runtime's Error until its first check.
const errNotProbed = "not checked yet"

// acquire is called by an actor that uses the connection, as it starts.
func (c *client) acquire() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.users++
}

// release is called by an actor that used the connection, as it stops.
func (c *client) release() error {
	c.mu.Lock()
	c.users--
	last := c.users == 0 && c.closing
	c.mu.Unlock()
	if last {
		return c.conn.Close()
	}
	return nil
}

// close closes the connection once the actors using it are done.
func (c *client) close() error {
	c.mu.Lock()
	c.closing = true
	last := c.users == 0
	c.mu.Unlock()
	if last {
		return c.conn.Close()
	}
	return nil
}

func (c *client) webSocket() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.spdyOnly == false
}

func (c *client) noWebSocket() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.spdyOnly = true
}

func (c *client) setInfo(info RuntimeInfo) {
	c.mu.Lock()
	defer c.mu.Unlock()
	info.Events = c.info.Events
	c.info = info
}

func (c *client) setEvents(on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.info.Events = on
}

func (c *client) getInfo() RuntimeInfo {
	c.mu.Lock()
	defer c.mu.Unlock()
	info := c.info
	info.Conditions = append([]Condition(nil), info.Conditions...)
	return info
}

func (c *client) count(method string, err error) {
	result := "ok"
	if err != nil {
		result = status.Code(err).String()
	}
	c.mu.Lock()
	c.calls[[2]string{path.Base(method), result}]++
	c.mu.Unlock()
}

func (c *client) countUnary(ctx context.Context, method string, req, resp any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	err := invoker(ctx, method, req, resp, cc, opts...)
	c.count(method, err)
	return err
}

func (c *client) countStream(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	s, err := streamer(ctx, desc, cc, method, opts...)
	c.count(method, err)
	return s, err
}

// takeCalls returns the calls counted since the last time, and forgets them.
func (c *client) takeCalls() map[[2]string]float64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := c.calls
	c.calls = map[[2]string]float64{}
	return out
}
