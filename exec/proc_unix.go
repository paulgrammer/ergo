//go:build unix

package exec

import (
	"bytes"
	"errors"
	"os"
	osexec "os/exec"
	"syscall"
	"time"

	"github.com/creack/pty"
)

// proc is a running command. Its process leads a process group (a session,
// with a terminal), so signals reach what it starts too.
type proc struct {
	cmd   *osexec.Cmd
	tty   *os.File   // the terminal's controlling side, with TTY
	stdin *os.File   // where input goes: a pipe, or the terminal
	outs  []*os.File // stdout and stderr, or the terminal
}

func startProc(p plan) (*proc, error) {
	cmd := osexec.Command(p.argv[0], p.argv[1:]...)
	cmd.Dir, cmd.Env = p.dir, p.env
	if p.tty {
		// pty makes the command a session leader with the terminal as its
		// controlling terminal.
		f, err := pty.StartWithSize(cmd, &pty.Winsize{Rows: p.rows, Cols: p.cols})
		if err != nil {
			return nil, err
		}
		return &proc{cmd: cmd, tty: f, stdin: f, outs: []*os.File{f}}, nil
	}

	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	var files []*os.File
	pipe := func() (r, w *os.File, err error) {
		r, w, err = os.Pipe()
		files = append(files, r, w)
		return
	}
	closeAll := func() {
		for _, f := range files {
			f.Close()
		}
	}
	inR, inW, err := pipe()
	if err != nil {
		closeAll()
		return nil, err
	}
	outR, outW, err := pipe()
	if err != nil {
		closeAll()
		return nil, err
	}
	errR, errW, err := pipe()
	if err != nil {
		closeAll()
		return nil, err
	}
	cmd.Stdin, cmd.Stdout, cmd.Stderr = inR, outW, errW
	if err := cmd.Start(); err != nil {
		closeAll()
		return nil, err
	}
	// The command has its own copies now.
	inR.Close()
	outW.Close()
	errW.Close()
	return &proc{cmd: cmd, stdin: inW, outs: []*os.File{outR, errR}}, nil
}

func (p *proc) pid() int {
	return p.cmd.Process.Pid
}

// signal signals the command's process group.
func (p *proc) signal(sig syscall.Signal) error {
	err := syscall.Kill(-p.pid(), sig)
	if errors.Is(err, syscall.ESRCH) {
		return nil // already gone
	}
	return err
}

func (p *proc) signalName(name string) error {
	sig, ok := signals[name]
	if ok == false {
		return errors.New("exec: unknown signal " + name)
	}
	return p.signal(sig)
}

func (p *proc) write(b []byte) (int, error) { return p.stdin.Write(b) }

func (p *proc) terminate() { p.signal(syscall.SIGTERM) }
func (p *proc) kill()      { p.signal(syscall.SIGKILL) }

func (p *proc) resize(rows, cols uint16) error {
	if p.tty == nil {
		return errors.New("exec: the session has no terminal")
	}
	return pty.Setsize(p.tty, &pty.Winsize{Rows: rows, Cols: cols})
}

// closeInput ends the command's input: the pipe closes, and a terminal gets
// an end-of-file character.
func (p *proc) closeInput() error {
	if p.tty != nil {
		_, err := p.tty.Write([]byte{4})
		return err
	}
	return p.stdin.Close()
}

// wait waits for the command to exit; its output may still be coming.
func (p *proc) wait() (code int, signal string, err error) {
	err = p.cmd.Wait()
	if p.cmd.ProcessState == nil {
		return -1, "", err
	}
	code, signal = exitInfo(p.cmd.ProcessState)
	return code, signal, nil
}

// close closes the parent's side of the streams.
func (p *proc) close() {
	for _, f := range p.outs {
		f.Close()
	}
	if p.tty == nil {
		p.stdin.Close()
	}
}

func exitInfo(state *os.ProcessState) (int, string) {
	if ws, ok := state.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		return -1, signalNames[ws.Signal()]
	}
	return state.ExitCode(), ""
}

var signals = map[string]syscall.Signal{
	"HUP": syscall.SIGHUP, "INT": syscall.SIGINT, "QUIT": syscall.SIGQUIT,
	"KILL": syscall.SIGKILL, "TERM": syscall.SIGTERM, "USR1": syscall.SIGUSR1,
	"USR2": syscall.SIGUSR2, "STOP": syscall.SIGSTOP, "CONT": syscall.SIGCONT,
	"WINCH": syscall.SIGWINCH,
}

var signalNames = func() map[syscall.Signal]string {
	m := map[syscall.Signal]string{}
	for name, sig := range signals {
		m[sig] = name
	}
	return m
}()

// runCollect runs a command to its end and collects its output.
func runCollect(p plan, maxOutput int, grace time.Duration) (Result, error) {
	cmd := osexec.Command(p.argv[0], p.argv[1:]...)
	cmd.Dir, cmd.Env = p.dir, p.env
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Stdin = bytes.NewReader(p.stdin)
	stdout, stderr := &capped{max: maxOutput}, &capped{max: maxOutput}
	cmd.Stdout, cmd.Stderr = stdout, stderr
	// Processes the command leaves behind may hold its output open: don't
	// wait for them longer than this after it exits.
	cmd.WaitDelay = grace

	started := time.Now()
	if err := cmd.Start(); err != nil {
		return Result{}, err
	}
	done := make(chan struct{})
	go func() {
		cmd.Wait()
		close(done)
	}()
	r := Result{}
	timer := time.NewTimer(p.timeout)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		r.TimedOut = true
		pgid := -cmd.Process.Pid
		syscall.Kill(pgid, syscall.SIGTERM)
		select {
		case <-done:
		case <-time.After(grace):
			syscall.Kill(pgid, syscall.SIGKILL)
			<-done
		}
	}
	r.Duration = time.Since(started)
	r.Code, r.Signal = exitInfo(cmd.ProcessState)
	r.Stdout, r.Stderr = stdout.buf.Bytes(), stderr.buf.Bytes()
	r.Truncated = stdout.truncated || stderr.truncated
	return r, nil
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
