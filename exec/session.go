package exec

import (
	"bytes"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

// session runs one started command. It sends the command's output to its
// caller as Output, takes input and control from it, and ends with Exited.
// The command ends with the session: when the caller goes away, the session
// terminates it.
type session struct {
	act.Actor
	options Options
	plan    plan
	caller  gen.PID
	mode    sessionMode
	proc    proc
	credit  *credit
	input   *inputQueue
	// For Run: the output collected.
	stdout, stderr *capped

	callerGone bool
	stopping   string // why the session ended the command
	started    time.Time
	bytesOut   uint64 // output sent to the caller
	bytesIn    uint64 // input from it
}

// sessionMode says what a session is for. A command on the node starts as
// the session does; one in a container once the session runs, as the
// runtime may pull an image first, and the session tells the manager
// whether it started.
type sessionMode struct {
	// ospid gets a command's process ID on the node.
	ospid *int
	// run: for Run, of a command in a container. The session collects the
	// output, and sends the Result to the manager, which answers to and
	// ref.
	run bool
	to  gen.PID
	ref gen.Ref
}

func factorySession() gen.ProcessBehavior {
	return &session{}
}

func (s *session) Init(args ...any) error {
	s.options, s.plan, s.caller, s.mode = args[0].(Options), args[1].(plan), args[2].(gen.PID), args[3].(sessionMode)
	s.credit = newCredit(s.options.Window)
	s.input = newInputQueue(s.options.Window)
	if s.plan.host() {
		p, err := startProc(s.plan)
		if err != nil {
			return err
		}
		s.proc = p
		s.started = time.Now()
		*s.mode.ospid = p.pid()
	}
	// The goroutines start once the session can receive their messages.
	return s.Send(s.PID(), messageBegin{})
}

// startContainer starts a command in a container.
func (s *session) startContainer() error {
	// A session may get input any time; a Run has what it's given.
	stdin := s.mode.run == false || len(s.plan.stdin) > 0
	if s.plan.image != "" {
		p, err := startPodProc(s, s.plan, stdin, s.options.KillGrace)
		if err != nil {
			return err
		}
		s.proc = p
	} else {
		p, err := startContainerProc(s, s.plan, stdin)
		if err != nil {
			return err
		}
		s.proc = p
	}
	s.started = time.Now()
	return nil
}

func (s *session) HandleMessage(from gen.PID, message any) error {
	switch m := message.(type) {
	case messageBegin:
		if s.proc == nil {
			err := s.startContainer()
			if err != nil {
				err = fmt.Errorf("exec: %s: %w", s.plan.label, err)
			}
			var tell error
			if s.mode.run {
				if err != nil {
					tell = s.Send(s.Parent(), messageRunDone{to: s.mode.to, ref: s.mode.ref, err: err, metric: s.plan.metric})
				}
			} else {
				tell = s.Send(s.Parent(), messageStarted{err: err})
			}
			if tell != nil {
				s.Log().Warning("tell the manager: %s", tell)
			}
			if err != nil {
				return gen.TerminateReasonNormal
			}
		}
		s.begin()
		return nil
	case messageChunk:
		if s.mode.run {
			out := s.stdout
			if m.stderr {
				out = s.stderr
			}
			_, _ = out.Write(m.data) // never fails: it drops what's past MaxOutput
			return nil
		}
		if s.callerGone {
			s.credit.give(len(m.data)) // nobody to wait for: keep reading
			return nil
		}
		s.bytesOut += uint64(len(m.data))
		if err := s.Send(s.caller, Output{Session: s.PID(), Tag: s.plan.tag, Stderr: m.stderr, Data: m.data}); err != nil {
			s.lostCaller()
		}
		return nil
	case messageDone:
		if s.mode.run {
			r := Result{
				Code: m.code, Signal: m.signal,
				Stdout: s.stdout.buf.Bytes(), Stderr: s.stderr.buf.Bytes(),
				Truncated: s.stdout.truncated || s.stderr.truncated,
				TimedOut:  s.stopping == "timed out",
				Duration:  time.Since(s.started),
			}
			var err error
			if m.err != nil && s.stopping == "" {
				err = fmt.Errorf("exec: %s: %w", s.plan.label, m.err)
			}
			if err := s.Send(s.Parent(), messageRunDone{to: s.mode.to, ref: s.mode.ref, result: r, err: err, metric: s.plan.metric}); err != nil {
				s.Log().Warning("tell the manager: %s", err)
			}
			return gen.TerminateReasonNormal
		}
		if s.options.Radar {
			r := result(m.code, m.signal, s.stopping == "timed out")
			if m.err != nil {
				r = "error"
			}
			countCommand(s, s.plan.metric, r)
		}
		if s.callerGone == false {
			e := Exited{Session: s.PID(), Tag: s.plan.tag, Code: m.code, Signal: m.signal, Error: s.stopping}
			if m.err != nil && e.Error == "" {
				e.Error = m.err.Error()
			}
			s.Send(s.caller, e)
		}
		return gen.TerminateReasonNormal
	case messageTimeout:
		s.stop("timed out")
		return nil
	case messageKill:
		s.proc.kill()
		return nil
	case gen.MessageDownPID:
		if m.PID == s.caller {
			s.lostCaller()
		}
		return nil
	}

	// The rest controls the command: only its caller, or this node, may.
	if from != s.caller && from.Node != s.Node().Name() {
		s.Log().Warning("%s may not control session %s", from, s.PID())
		return nil
	}
	if s.proc == nil {
		return nil // not started yet
	}
	switch m := message.(type) {
	case messageAck:
		s.credit.give(m.Bytes)
	case messageInput:
		s.bytesIn += uint64(len(m.Data))
		if s.input.push(m.Data) == false {
			s.Log().Warning("input dropped: the command hasn't read the last %d bytes", s.options.Window)
		}
	case messageCloseInput:
		s.input.close()
	case messageResize:
		if err := s.proc.resize(m.Rows, m.Cols); err != nil {
			s.Log().Warning("resize: %s", err)
		}
	case messageSignal:
		if err := s.proc.signalName(m.Name); err != nil {
			s.Log().Warning("signal %s: %s", m.Name, err)
		}
	default:
		s.Log().Warning("unexpected message from %s: %T", from, message)
	}
	return nil
}

func (s *session) begin() {
	if s.mode.run {
		// The output is collected, up to MaxOutput.
		s.stdout, s.stderr = &capped{max: s.options.MaxOutput}, &capped{max: s.options.MaxOutput}
		s.credit.unlimited()
	} else if err := s.MonitorPID(s.caller); err != nil {
		s.lostCaller()
	}
	if s.plan.timeout > 0 {
		s.SendAfter(s.PID(), messageTimeout{}, s.plan.timeout)
	}
	node, pid := s.Node(), s.PID()
	outs := s.proc.outputs()
	readers := make([]*reader, len(outs))
	var wg sync.WaitGroup
	for i, f := range outs {
		r := &reader{f: f, stderr: i == 1, lines: s.plan.lines, credit: s.credit, node: node, to: pid}
		readers[i] = r
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.run(min(chunkSize, s.options.Window))
		}()
	}
	if s.mode.run {
		go func(p proc, stdin []byte) {
			// A command that doesn't read its input fails the write: it
			// ends as it does.
			if len(stdin) > 0 {
				if _, err := p.write(stdin); err != nil {
					return
				}
			}
			_ = p.closeInput()
		}(s.proc, s.plan.stdin)
	} else {
		go s.input.run(s.proc)
	}

	p := s.proc
	go func() {
		code, signal, err := p.wait()
		// Output may still be in the streams, or come from processes the
		// command left behind. Take it, but don't wait on those forever.
		exited := time.Now()
		finished := make(chan struct{})
		go func() {
			wg.Wait()
			close(finished)
		}()
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
	drain:
		for {
			select {
			case <-finished:
				break drain
			case <-tick.C:
				if idleSince(readers, exited) > drainAfterExit {
					p.closeOutputs()
					<-finished
					break drain
				}
			}
		}
		node.Send(pid, messageDone{code: code, signal: signal, err: err})
	}()
}

// stop ends the command: SIGTERM, then SIGKILL after the grace period.
func (s *session) stop(reason string) {
	if s.stopping != "" {
		return
	}
	s.stopping = reason
	s.proc.terminate()
	s.SendAfter(s.PID(), messageKill{}, s.options.KillGrace)
}

func (s *session) lostCaller() {
	if s.callerGone {
		return
	}
	s.callerGone = true
	s.credit.unlimited()
	s.stop("the caller went away")
}

func (s *session) Terminate(reason error) {
	if s.proc == nil {
		return
	}
	if pp, ok := s.proc.(*podProc); ok && reason == gen.TerminateReasonShutdown {
		// The application stops: cri removes the pod as it stops too.
		pp.release(false)
		s.credit.unlimited()
		s.input.end()
		return
	}
	// Whatever the command left running goes with the session.
	s.proc.kill()
	s.credit.unlimited()
	s.input.end()
	s.proc.close()
}

// reader sends a stream's output to its session, as the caller's
// acknowledgements allow.
type reader struct {
	f      io.Reader
	stderr bool
	lines  bool // send whole lines
	credit *credit
	node   gen.Node
	to     gen.PID

	lastRead atomic.Int64 // unix nanoseconds
	waiting  atomic.Bool  // for credit, not for output
}

func (r *reader) run(size int) {
	buf := make([]byte, size)
	var pending []byte // lines mode: the start of a line
	for {
		n, err := r.f.Read(buf[len(pending):])
		if n > 0 {
			r.lastRead.Store(time.Now().UnixNano())
		}
		data := buf[:len(pending)+n]
		pending = nil
		if r.lines && err == nil {
			// Keep a line's start for the next read, unless it fills the
			// buffer: then it goes as it is.
			if i := bytes.LastIndexByte(data, '\n'); i < len(data)-1 && len(data) < size {
				pending = data[i+1:]
				data = data[:i+1]
			}
		}
		if len(data) > 0 && r.send(data) == false {
			return
		}
		if len(pending) > 0 {
			copy(buf, pending)
			pending = buf[:len(pending)]
		}
		if err != nil {
			return // EOF, or EIO when a terminal's last user closes it
		}
	}
}

func (r *reader) send(data []byte) bool {
	data = append([]byte(nil), data...)
	r.waiting.Store(true)
	ok := r.credit.take(len(data))
	r.waiting.Store(false)
	return ok && r.node.Send(r.to, messageChunk{stderr: r.stderr, data: data}) == nil
}

// idleSince is how long no reader has read anything since t, or zero if
// one waits for the caller (a slow caller isn't a stuck stream).
func idleSince(readers []*reader, t time.Time) time.Duration {
	last := t
	for _, r := range readers {
		if r.waiting.Load() {
			return 0
		}
		if at := time.Unix(0, r.lastRead.Load()); at.After(last) {
			last = at
		}
	}
	return time.Since(last)
}

// credit is the output a session may send before its caller acknowledges.
type credit struct {
	mu    sync.Mutex
	cond  *sync.Cond
	avail int
	max   int
	free  bool // nobody acknowledges: don't count
}

func newCredit(window int) *credit {
	c := &credit{avail: window, max: window}
	c.cond = sync.NewCond(&c.mu)
	return c
}

func (c *credit) take(n int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for c.avail < n && c.free == false {
		c.cond.Wait()
	}
	if c.free == false {
		c.avail -= n
	}
	return true
}

func (c *credit) give(n int) {
	c.mu.Lock()
	c.avail = min(c.avail+n, c.max)
	c.mu.Unlock()
	c.cond.Broadcast()
}

// unlimited stops counting: nobody acknowledges any more.
func (c *credit) unlimited() {
	c.mu.Lock()
	c.free = true
	c.mu.Unlock()
	c.cond.Broadcast()
}

// inputQueue holds input until the command reads it, up to max bytes.
type inputQueue struct {
	mu     sync.Mutex
	cond   *sync.Cond
	queue  [][]byte
	size   int
	max    int
	closed bool // no more input: close the command's once written
	ended  bool // the session ends: stop
}

func newInputQueue(max int) *inputQueue {
	q := &inputQueue{max: max}
	q.cond = sync.NewCond(&q.mu)
	return q
}

func (q *inputQueue) push(b []byte) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed || q.size+len(b) > q.max {
		return false
	}
	q.queue = append(q.queue, b)
	q.size += len(b)
	q.cond.Signal()
	return true
}

func (q *inputQueue) close() {
	q.mu.Lock()
	q.closed = true
	q.mu.Unlock()
	q.cond.Signal()
}

func (q *inputQueue) end() {
	q.mu.Lock()
	q.ended = true
	q.mu.Unlock()
	q.cond.Signal()
}

func (q *inputQueue) run(p proc) {
	for {
		q.mu.Lock()
		for len(q.queue) == 0 && q.closed == false && q.ended == false {
			q.cond.Wait()
		}
		if q.ended {
			q.mu.Unlock()
			return
		}
		if len(q.queue) == 0 { // closed, and all written
			q.mu.Unlock()
			p.closeInput()
			return
		}
		b := q.queue[0]
		q.queue = q.queue[1:]
		q.size -= len(b)
		q.mu.Unlock()
		if _, err := p.write(b); err != nil {
			return
		}
	}
}

func (s *session) HandleInspect(from gen.PID, item ...string) map[string]string {
	pid := 0
	if s.proc != nil {
		pid = s.proc.pid()
	}
	return map[string]string{
		"command":   s.plan.label,
		"tag":       s.plan.tag,
		"caller":    s.caller.String(),
		"image":     s.plan.image,
		"container": s.plan.container,
		"pid":       fmt.Sprint(pid),
		"tty":       fmt.Sprint(s.plan.tty),
		"started":   s.started.Format(time.RFC3339),
		"bytes_out": fmt.Sprint(s.bytesOut),
		"bytes_in":  fmt.Sprint(s.bytesIn),
		"stopping":  s.stopping,
	}
}
