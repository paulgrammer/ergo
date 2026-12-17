package tailscale

import (
	"context"
	"io"
	"net"
	"net/netip"
	"testing"
	"time"

	"ergo.services/ergo/gen"
)

func loopbackForwarder(t *testing.T, target string) *forwarder {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := newForwarder(l, func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", target)
	})
	t.Cleanup(f.close)
	return f
}

func TestForwarder_Pipes(t *testing.T) {
	f := loopbackForwarder(t, echoServer(t, ">"))
	addr := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), f.port()).String()
	if got := roundTrip(t, addr, "ping"); got != ">ping" {
		t.Fatalf("got %q", got)
	}
}

// A half-close is passed on: the far side sees EOF and can still answer.
func TestForwarder_HalfClose(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() {
		c, err := l.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		b, _ := io.ReadAll(c) // until the client's half-close
		c.Write(append([]byte("got "), b...))
	}()

	f := loopbackForwarder(t, l.Addr().String())
	c, err := net.Dial("tcp", netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), f.port()).String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.Write([]byte("request"))
	c.(*net.TCPConn).CloseWrite()
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	reply, err := io.ReadAll(c)
	if err != nil || string(reply) != "got request" {
		t.Fatalf("reply %q, %v", reply, err)
	}
}

// Closing a forwarder ends the connections it carries.
func TestForwarder_CloseEndsConnections(t *testing.T) {
	f := loopbackForwarder(t, echoServer(t, ""))
	addr := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), f.port()).String()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	roundTrip(t, addr, "warm up")

	done := make(chan struct{})
	go func() {
		f.close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("close did not return")
	}
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.Read(make([]byte, 1)); err == nil {
		t.Fatal("connection still open")
	}
	if _, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
		t.Fatal("still accepting")
	}
}

func TestIdentity_RoundTrip(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := serveIdentity(l, identity{Node: "a@host", Port: 15000, TLS: true})
	defer srv.Close()

	port := netip.MustParseAddrPort(l.Addr().String()).Port()
	dial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, network, addr)
	}
	id, err := fetchIdentity(context.Background(), dial, "127.0.0.1", port)
	if err != nil {
		t.Fatal(err)
	}
	if id.Node != "a@host" || id.Port != 15000 || id.TLS == false {
		t.Fatalf("identity = %+v", id)
	}
}

func TestHostname(t *testing.T) {
	for in, want := range map[gen.Atom]string{
		"worker1@host1":         "worker1-host1",
		"API@Host.Example.com":  "api-host-example-com",
		"__x@@y__":              "x-y",
		"@":                     "ergo",
		gen.Atom(longName(100)): longName(63),
	} {
		if got := Hostname(in); got != want {
			t.Errorf("Hostname(%q) = %q, want %q", in, got, want)
		}
	}
}

func longName(n int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = 'a'
	}
	return string(b)
}

func TestValidate(t *testing.T) {
	bad := []Options{
		{AdvertiseTags: []string{"ergo"}},
		{PeerTags: []string{"tag:"}},
		{Routes: []Route{{Host: "100.64.0.2"}}},
		{Routes: []Route{{Match: "(", Host: "100.64.0.2"}}},
		{Routes: []Route{{Match: "a@.*"}}},
	}
	for _, o := range bad {
		if err := validate(applyDefaults(o)); err == nil {
			t.Errorf("validate(%+v) passed", o)
		}
	}
	if err := validate(applyDefaults(Options{AdvertiseTags: []string{"tag:ergo"}})); err != nil {
		t.Errorf("valid options: %s", err)
	}
}
