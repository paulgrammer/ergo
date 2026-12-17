package tailscale

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"sync"
)

// forwarder accepts connections on a listener and pipes each to a connection
// from dial. In userspace mode it is how Ergo reaches the tailnet: outbound, a
// listener on 127.0.0.1 dials a peer over Tailscale; inbound, a tailnet
// listener dials the local acceptor.
//
// close stops it and every connection it carries.
type forwarder struct {
	l    net.Listener
	dial func(ctx context.Context) (net.Conn, error)

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu    sync.Mutex
	conns map[net.Conn]struct{}
	done  bool
}

func newForwarder(l net.Listener, dial func(ctx context.Context) (net.Conn, error)) *forwarder {
	ctx, cancel := context.WithCancel(context.Background())
	f := &forwarder{
		l:      l,
		dial:   dial,
		ctx:    ctx,
		cancel: cancel,
		conns:  make(map[net.Conn]struct{}),
	}
	f.wg.Add(1)
	go f.serve()
	return f
}

// port is the port it listens on.
func (f *forwarder) port() uint16 {
	ap, err := netip.ParseAddrPort(f.l.Addr().String())
	if err != nil {
		return 0
	}
	return ap.Port()
}

func (f *forwarder) serve() {
	defer f.wg.Done()
	for {
		c, err := f.l.Accept()
		if err != nil {
			if f.ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		if f.track(c) == false {
			c.Close()
			return
		}
		f.wg.Add(1)
		go f.handle(c)
	}
}

func (f *forwarder) handle(in net.Conn) {
	defer f.wg.Done()
	defer f.untrack(in)
	out, err := f.dial(f.ctx)
	if err != nil {
		in.Close()
		return
	}
	if f.track(out) == false {
		in.Close()
		out.Close()
		return
	}
	defer f.untrack(out)
	pipe(in, out)
}

func (f *forwarder) track(c net.Conn) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.done {
		return false
	}
	f.conns[c] = struct{}{}
	return true
}

func (f *forwarder) untrack(c net.Conn) {
	f.mu.Lock()
	delete(f.conns, c)
	f.mu.Unlock()
}

func (f *forwarder) close() {
	f.mu.Lock()
	if f.done {
		f.mu.Unlock()
		return
	}
	f.done = true
	conns := make([]net.Conn, 0, len(f.conns))
	for c := range f.conns {
		conns = append(conns, c)
	}
	f.mu.Unlock()

	f.cancel()
	f.l.Close()
	for _, c := range conns {
		c.Close()
	}
	f.wg.Wait()
}

// pipe copies both ways until both directions are done, passing a half-close
// on, then closes both.
func pipe(a, b net.Conn) {
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		copyHalf(b, a)
	}()
	go func() {
		defer wg.Done()
		copyHalf(a, b)
	}()
	wg.Wait()
	a.Close()
	b.Close()
}

type closeWriter interface {
	CloseWrite() error
}

// copyHalf copies src to dst, then tells dst no more is coming. Without
// half-close support, it closes both, ending the other direction too.
func copyHalf(dst, src net.Conn) {
	_, err := io.Copy(dst, src)
	if cw, ok := dst.(closeWriter); ok && err == nil {
		if cw.CloseWrite() == nil {
			return
		}
	}
	dst.Close()
	src.Close()
}
