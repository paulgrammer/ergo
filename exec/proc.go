package exec

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
	"github.com/paulgrammer/ergo/cri"
)

// proc is a running command: on the node (hostProc), in a running container
// (containerProc), or in a pod made from an image (podProc).
type proc interface {
	// pid is the command's process ID on the node; 0 in a container.
	pid() int
	// outputs are stdout and stderr, or the terminal alone.
	outputs() []io.Reader
	write(b []byte) (int, error)
	// closeInput ends the command's input: a terminal gets an end-of-file
	// character.
	closeInput() error
	resize(rows, cols uint16) error
	signalName(name string) error
	// terminate asks the command to end, and kill makes it.
	terminate()
	kill()
	// wait waits for the command to exit; its output may still be coming.
	wait() (code int, signal string, err error)
	// closeOutputs ends the outputs, for a command that left something
	// holding them; close ends what's left once the session ends.
	closeOutputs()
	close()
}

var (
	errNoInput  = errors.New("exec: the command has no input")
	errNoSignal = errors.New("exec: the CRI can't signal a command in a container; in a terminal, INT and QUIT are written to it as ^C and ^\\")
)

// controlChars are the signals a terminal sends for a character.
var controlChars = map[string]byte{"INT": 3, "QUIT": 0x1c}

// containerProc is a command run in a running container, with cri.Exec.
type containerProc struct {
	stream *cri.Stream
	tty    bool
}

func startContainerProc(process gen.Process, p plan, stdin bool) (*containerProc, error) {
	o := cri.StreamOptions{Stdin: stdin, TTY: p.tty, Rows: p.rows, Cols: p.cols}
	s, err := cri.Exec(process, p.pod(), p.ctr(), p.argv, o)
	if err != nil {
		return nil, err
	}
	return &containerProc{stream: s, tty: p.tty}, nil
}

func (c *containerProc) pid() int { return 0 }

func (c *containerProc) outputs() []io.Reader { return streamOutputs(c.stream) }

func (c *containerProc) write(b []byte) (int, error) {
	if c.stream.Stdin == nil {
		return 0, errNoInput
	}
	return c.stream.Stdin.Write(b)
}

func (c *containerProc) closeInput() error {
	if c.tty {
		_, err := c.write([]byte{4})
		return err
	}
	if c.stream.Stdin == nil {
		return nil
	}
	return c.stream.Stdin.Close()
}

func (c *containerProc) resize(rows, cols uint16) error { return c.stream.Resize(rows, cols) }

func (c *containerProc) signalName(name string) error {
	if ch, ok := controlChars[name]; ok && c.tty {
		_, err := c.write([]byte{ch})
		return err
	}
	return errNoSignal
}

// terminate and kill close the stream: the CRI has no call to signal the
// command. In a terminal, that hangs it up.
func (c *containerProc) terminate() { closeStream(c.stream) }
func (c *containerProc) kill()      { closeStream(c.stream) }

func (c *containerProc) wait() (int, string, error) {
	code, err := c.stream.Wait()
	if err != nil {
		return -1, "", err
	}
	return code, "", nil
}

func (c *containerProc) closeOutputs() { closeStream(c.stream) }
func (c *containerProc) close()        { closeStream(c.stream) }

// podProc is a command run in a pod of its own, made from an image with
// cri.Run, and removed once the session ends. Its output comes from the
// container's terminal (cri.Attach), or without one from its log file
// (cri.Follow), which holds it from the start; input then goes through an
// attach of its own.
type podProc struct {
	node  gen.Node
	name  string
	tty   bool
	grace time.Duration // between SIGTERM and SIGKILL
	main  *cri.Stream   // the output
	input *cri.Stream   // without a terminal: the input, if any

	stopping atomic.Bool
	killing  atomic.Bool
	exited   atomic.Bool
	once     sync.Once
}

// podContainer is the name of the container in a command's pod.
const podContainer = "cmd"

func startPodProc(process gen.Process, p plan, stdin bool, grace time.Duration) (*podProc, error) {
	b := make([]byte, 6)
	if _, err := rand.Read(b); err != nil {
		return nil, err
	}
	pod := cri.Pod{
		Name: "exec-" + hex.EncodeToString(b),
		Containers: []cri.Container{{
			Name:       podContainer,
			Image:      p.image,
			Command:    p.argv,
			Env:        p.env,
			WorkingDir: p.dir,
			Mounts:     p.mounts,
			Privileged: p.privileged,
			TTY:        p.tty,
			Stdin:      stdin || p.tty,
			// Without a terminal, input goes through an attach of its own:
			// closing it closes the container's (CloseStdin). A terminal's
			// end is Ctrl-D.
			StdinOnce: stdin && p.tty == false,
		}},
		RestartPolicy: cri.RestartNever,
	}
	if _, err := cri.Run(process, pod); err != nil {
		_ = cri.Remove(process, pod.Name) // whatever was made of it, if anything
		return nil, err
	}
	pp := &podProc{node: process.Node(), name: pod.Name, tty: p.tty, grace: grace}
	o := cri.StreamOptions{Stdin: pod.Containers[0].Stdin, Rows: p.rows, Cols: p.cols}
	var err error
	if p.tty {
		pp.main, err = cri.Attach(process, pod.Name, "", o)
		if errors.Is(err, cri.ErrNotFound) {
			// It exited already: its log has what it wrote.
			pp.main, err = cri.Follow(process, pod.Name, "")
		}
	} else {
		pp.main, err = cri.Follow(process, pod.Name, "")
		if err == nil && stdin {
			pp.input, err = cri.Attach(process, pod.Name, "", o)
			switch {
			case errors.Is(err, cri.ErrNotFound):
				pp.input, err = nil, nil // it exited already: nothing reads input
			case err == nil:
				// The output is the log's.
				for _, r := range streamOutputs(pp.input) {
					go func() { _, _ = io.Copy(io.Discard, r) }()
				}
			}
		}
	}
	if err != nil {
		if pp.main != nil {
			closeStream(pp.main)
		}
		_ = cri.Remove(process, pod.Name) // best effort: cri removes it as it stops otherwise
		return nil, fmt.Errorf("%s: %w", p.image, err)
	}
	return pp, nil
}

func (p *podProc) pid() int { return 0 }

func (p *podProc) outputs() []io.Reader { return streamOutputs(p.main) }

// in is where input goes.
func (p *podProc) in() io.WriteCloser {
	switch {
	case p.tty:
		return p.main.Stdin
	case p.input != nil:
		return p.input.Stdin
	}
	return nil
}

func (p *podProc) write(b []byte) (int, error) {
	in := p.in()
	if in == nil {
		return 0, errNoInput
	}
	return in.Write(b)
}

func (p *podProc) closeInput() error {
	if p.tty {
		_, err := p.write([]byte{4})
		return err
	}
	if in := p.in(); in != nil {
		return in.Close()
	}
	return nil
}

func (p *podProc) resize(rows, cols uint16) error { return p.main.Resize(rows, cols) }

// signalName writes INT and QUIT to a terminal, and stops the pod for TERM
// (SIGTERM, then SIGKILL after KillGrace) and KILL (SIGKILL at once).
func (p *podProc) signalName(name string) error {
	if ch, ok := controlChars[name]; ok && p.tty {
		_, err := p.write([]byte{ch})
		return err
	}
	switch name {
	case "TERM":
		p.terminate()
		return nil
	case "KILL":
		p.kill()
		return nil
	}
	return errNoSignal
}

// terminate stops the pod: the runtime kills it if it hasn't exited after
// the grace period.
func (p *podProc) terminate() {
	if p.exited.Load() || p.stopping.Swap(true) {
		return
	}
	p.stop(p.grace)
}

// kill kills the pod at once.
func (p *podProc) kill() {
	if p.exited.Load() || p.killing.Swap(true) {
		return
	}
	p.stopping.Store(true)
	p.stop(0)
}

func (p *podProc) stop(timeout time.Duration) {
	name := p.name
	errand(p.node, func(process gen.Process) {
		if err := cri.StopWithTimeout(process, name, timeout); err != nil && errors.Is(err, cri.ErrNotFound) == false {
			process.Log().Warning("stop pod %s: %s", name, err)
		}
	})
}

func (p *podProc) wait() (int, string, error) {
	code, err := p.main.Wait()
	p.exited.Store(true)
	if p.input != nil {
		closeStream(p.input)
	}
	if err != nil {
		return -1, "", err
	}
	// The runtime reports a process a signal ended as 128 + the signal.
	if name, ok := exitSignals[code-128]; ok && p.stopping.Load() {
		return -1, name, nil
	}
	return code, "", nil
}

var exitSignals = map[int]string{1: "HUP", 2: "INT", 3: "QUIT", 9: "KILL", 15: "TERM"}

func (p *podProc) closeOutputs() { closeStream(p.main) }

// close removes the pod, with its logs, unless the application stops: cri
// removes the pods from Run when it stops, right after exec.
func (p *podProc) close() { p.release(true) }

func (p *podProc) release(remove bool) {
	p.once.Do(func() {
		closeStream(p.main)
		if p.input != nil {
			closeStream(p.input)
		}
		if remove == false {
			return
		}
		name := p.name
		errand(p.node, func(process gen.Process) {
			if err := cri.Remove(process, name); err != nil && errors.Is(err, cri.ErrNotFound) == false {
				process.Log().Warning("remove pod %s: %s", name, err)
			}
		})
	})
}

// closeStream closes a stream, which never fails.
func closeStream(s *cri.Stream) { _ = s.Close() }

func streamOutputs(s *cri.Stream) []io.Reader {
	outs := []io.Reader{s.Stdout}
	if s.Stderr != nil {
		outs = append(outs, s.Stderr)
	}
	return outs
}

// errand runs f once in a process of its own, so that what calls cri needn't
// wait for it (a stop takes the grace period), or may not call any more (a
// session that terminates).
func errand(node gen.Node, f func(gen.Process)) {
	if _, err := node.Spawn(factoryErrand, gen.ProcessOptions{}, f); err != nil {
		node.Log().Warning("exec: %s", err)
	}
}

type errandProcess struct {
	act.Actor
	f func(gen.Process)
}

type messageErrand struct{}

func factoryErrand() gen.ProcessBehavior {
	return &errandProcess{}
}

func (e *errandProcess) Init(args ...any) error {
	e.f = args[0].(func(gen.Process))
	return e.Send(e.PID(), messageErrand{})
}

func (e *errandProcess) HandleMessage(from gen.PID, message any) error {
	// Nothing to do once cri stops: it removes its pods itself.
	if info, err := e.Node().ApplicationInfo(cri.Name); err == nil && info.State == gen.ApplicationStateRunning {
		e.f(e)
	}
	return gen.TerminateReasonNormal
}

// capped keeps the first max bytes written to it.
type capped struct {
	buf       bytes.Buffer
	max       int
	truncated bool
}

func (c *capped) Write(b []byte) (int, error) {
	room := c.max - c.buf.Len()
	if len(b) > room {
		c.truncated = true
		c.buf.Write(b[:max(room, 0)])
		return len(b), nil
	}
	return c.buf.Write(b)
}
