package cri

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"sync"
	"time"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
	utilexec "k8s.io/client-go/util/exec"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
	"k8s.io/streaming/pkg/httpstream"
)

// ErrClosed is returned by Stream.Wait for a stream closed with
// Stream.Close before the process exited.
var ErrClosed = errors.New("cri: the stream was closed")

// Stream is a process's input and output: a command run with Exec, a
// container's main process with Attach, or a container's log with Follow.
//
// Read Stdout and Stderr until they end, as with the pipes of os/exec: the
// process waits while what it wrote isn't read. They end once the process
// exits, or Close is called. A Stream is a Go value, local to its node.
type Stream struct {
	// Stdin is the process's standard input, if StreamOptions.Stdin was
	// set; nil otherwise. Closing it closes the process's input.
	Stdin io.WriteCloser
	// Stdout is the process's standard output, and with a terminal its
	// standard error too.
	Stdout io.Reader
	// Stderr is the process's standard error; nil with a terminal.
	Stderr io.Reader

	tty    bool
	ctx    context.Context
	cancel context.CancelFunc

	stdinR  *io.PipeReader
	stdoutR *io.PipeReader
	stdoutW *io.PipeWriter
	stderrR *io.PipeReader
	stderrW *io.PipeWriter

	sizeMu sync.Mutex
	sizes  chan remotecommand.TerminalSize

	done   chan struct{}
	code   int
	err    error
	closed bool
	mu     sync.Mutex
}

func newStream(o StreamOptions) *Stream {
	ctx, cancel := context.WithCancel(context.Background())
	s := &Stream{tty: o.TTY, ctx: ctx, cancel: cancel, done: make(chan struct{}), sizes: make(chan remotecommand.TerminalSize, 1)}
	if o.Stdin {
		r, w := io.Pipe()
		s.stdinR, s.Stdin = r, w
	}
	s.stdoutR, s.stdoutW = io.Pipe()
	s.Stdout = s.stdoutR
	if o.TTY == false {
		s.stderrR, s.stderrW = io.Pipe()
		s.Stderr = s.stderrR
	}
	if o.TTY && o.Rows > 0 && o.Cols > 0 {
		s.sizes <- remotecommand.TerminalSize{Width: o.Cols, Height: o.Rows}
	}
	return s
}

// Resize changes the size of the process's terminal.
func (s *Stream) Resize(rows, cols uint16) error {
	if s.tty == false {
		return errors.New("cri: the stream has no terminal")
	}
	select {
	case <-s.done:
		return errors.New("cri: the process exited")
	default:
	}
	s.sizeMu.Lock()
	defer s.sizeMu.Unlock()
	// The latest size wins over one not taken yet.
	select {
	case <-s.sizes:
	default:
	}
	s.sizes <- remotecommand.TerminalSize{Width: cols, Height: rows}
	return nil
}

// Next is the stream's remotecommand.TerminalSizeQueue.
func (s *Stream) Next() *remotecommand.TerminalSize {
	select {
	case size := <-s.sizes:
		return &size
	case <-s.ctx.Done():
		return nil
	}
}

// Wait waits for the process to exit, and returns its exit code. An exit
// code other than 0 is no error; err is set when the exit code isn't known:
// the stream failed, or was closed (ErrClosed).
func (s *Stream) Wait() (code int, err error) {
	<-s.done
	return s.code, s.err
}

// Done is closed once the process has exited, or the stream ended.
func (s *Stream) Done() <-chan struct{} {
	return s.done
}

// Close ends the stream: Stdout and Stderr end, Stdin fails, and the
// connection to the process is closed. A process run with Exec may go on
// running in the container; the runtime has no call to signal it.
func (s *Stream) Close() error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	s.cancel()
	if s.Stdin != nil {
		_ = s.Stdin.Close() // a pipe: never fails
	}
	s.stdoutR.CloseWithError(ErrClosed)
	if s.stderrR != nil {
		s.stderrR.CloseWithError(ErrClosed)
	}
	return nil
}

func (s *Stream) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// finish ends the output and records how the process exited.
func (s *Stream) finish(code int, err error) {
	// Pipes: closing them never fails.
	_ = s.stdoutW.Close()
	if s.stderrW != nil {
		_ = s.stderrW.Close()
	}
	if s.Stdin != nil {
		// The input ends too: what copies it reads EOF, and writes fail.
		_ = s.Stdin.Close()
	}
	if s.isClosed() && err != nil {
		code, err = -1, ErrClosed
	}
	s.code, s.err = code, err
	s.cancel()
	close(s.done)
}

// exec runs a command in a container, through the runtime's streaming
// server.
func (c caller) exec(id string, argv []string, o StreamOptions) (*Stream, error) {
	request := func() (string, error) {
		ctx, cancel := c.ctx()
		defer cancel()
		resp, err := c.client.runtime.Exec(ctx, &runtimeapi.ExecRequest{
			ContainerId: id,
			Cmd:         argv,
			Tty:         o.TTY,
			Stdin:       o.Stdin,
			Stdout:      true,
			Stderr:      o.TTY == false,
		})
		if err != nil {
			return "", fmt.Errorf("cri: exec: %w", err)
		}
		return resp.GetUrl(), nil
	}
	return c.connect(request, o, nil)
}

// attach connects to a container's main process.
func (c caller) attach(id string, o StreamOptions) (*Stream, error) {
	request := func() (string, error) {
		ctx, cancel := c.ctx()
		defer cancel()
		resp, err := c.client.runtime.Attach(ctx, &runtimeapi.AttachRequest{
			ContainerId: id,
			Tty:         o.TTY,
			Stdin:       o.Stdin,
			Stdout:      true,
			Stderr:      o.TTY == false,
		})
		if err != nil {
			return "", fmt.Errorf("cri: attach: %w", err)
		}
		return resp.GetUrl(), nil
	}
	// The attach ends when the container exits; its exit code is the
	// container's.
	return c.connect(request, o, func() (int, error) { return c.waitExit(id) })
}

// waitExit waits a little for a container whose output ended to be seen
// exited, and returns its exit code.
func (c caller) waitExit(id string) (int, error) {
	deadline := time.Now().Add(10 * time.Second)
	for {
		ctx, cancel := c.ctx()
		st, err := c.client.runtime.ContainerStatus(ctx, &runtimeapi.ContainerStatusRequest{ContainerId: id})
		cancel()
		switch {
		case notFound(err):
			return -1, fmt.Errorf("%w: the container is gone", ErrNotFound)
		case err == nil && st.GetStatus().GetState() == runtimeapi.ContainerState_CONTAINER_EXITED:
			return int(st.GetStatus().GetExitCode()), nil
		case time.Now().After(deadline):
			if err == nil {
				err = errors.New("cri: the output ended, and the container still runs")
			}
			return -1, err
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// connect asks the runtime for a streaming URL with request, and connects
// to it. It returns once the runtime has given the URL; the connection is
// made in the background. exit, if set, gives the exit code once the stream
// ends.
func (c caller) connect(request func() (string, error), o StreamOptions, exit func() (int, error)) (*Stream, error) {
	first, err := request()
	if err != nil {
		return nil, err
	}
	s := newStream(o)
	opts := remotecommand.StreamOptions{Stdout: s.stdoutW, Tty: o.TTY}
	if s.stdinR != nil {
		opts.Stdin = s.stdinR
	}
	if s.stderrW != nil {
		opts.Stderr = s.stderrW
	}
	if o.TTY {
		opts.TerminalSizeQueue = s
	}
	go func() {
		code, err := exitResult(c.client.stream(s.ctx, first, request, opts))
		if exit != nil && s.isClosed() == false {
			code, err = exit()
		}
		s.finish(code, err)
	}()
	return s, nil
}

// stream streams a process's input and output through a URL of the
// runtime's streaming server: over websocket, or SPDY if the server doesn't
// upgrade to websocket (the v5 protocol, which can close the process's
// input). A URL serves one request, so SPDY gets another one from request.
// Once a runtime refused websocket, it isn't asked again.
func (c *client) stream(ctx context.Context, raw string, request func() (string, error), opts remotecommand.StreamOptions) error {
	if c.webSocket() {
		ws, err := remotecommand.NewWebSocketExecutor(&rest.Config{}, "GET", raw)
		if err != nil {
			return fmt.Errorf("cri: websocket: %w", err)
		}
		err = ws.StreamWithContext(ctx, opts)
		if err == nil || (httpstream.IsUpgradeFailure(err) == false && httpstream.IsHTTPSProxyError(err) == false) {
			return err
		}
		c.noWebSocket()
		if raw, err = request(); err != nil {
			return err
		}
	}
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("cri: streaming URL %q: %w", raw, err)
	}
	spdy, err := remotecommand.NewSPDYExecutor(&rest.Config{}, "POST", u)
	if err != nil {
		return fmt.Errorf("cri: spdy: %w", err)
	}
	return spdy.StreamWithContext(ctx, opts)
}

// exitResult reads a process's exit code from how its stream ended.
func exitResult(err error) (int, error) {
	if err == nil {
		return 0, nil
	}
	var exit utilexec.ExitError
	if errors.As(err, &exit) && exit.Exited() {
		return exit.ExitStatus(), nil
	}
	return -1, err
}
