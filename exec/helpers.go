package exec

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"ergo.services/ergo/gen"
)

var (
	// ErrNotRunning is returned when the application doesn't run on the
	// node asked.
	ErrNotRunning = errors.New("exec: the application is not running")
	// ErrAccessDenied is returned when the node's Options don't let the
	// caller's node run the command.
	ErrAccessDenied = errors.New("exec: access denied")
	// ErrUnknownCommand is returned for a Name the node doesn't define.
	ErrUnknownCommand = errors.New("exec: unknown command")

	errNoOptions = errors.New("exec: missing options in the application env")
)

// Run runs a command on this node and returns once it has ended.
func Run(process gen.Process, cmd Cmd) (Result, error) {
	return RunOn(process, process.Node().Name(), cmd)
}

// RunOn runs a command on node and returns once it has ended. A non-zero
// exit code isn't an error: see Result.Code. It waits for Cmd.Timeout (or
// DefaultRunTimeout without one) and DefaultCallTimeout more, and
// DefaultImageWait more with an Image: set Timeout for a command the node
// lets run longer.
func RunOn(process gen.Process, node gen.Atom, cmd Cmd) (Result, error) {
	wait := cmd.Timeout
	if wait <= 0 {
		wait = DefaultRunTimeout
	}
	if cmd.Image != "" {
		wait += DefaultImageWait
	}
	r, err := call(process, node, requestRun{Cmd: cmd}, DefaultCallTimeout+int((wait+time.Second-1)/time.Second))
	return r.Result, err
}

// Start starts a session on this node.
func Start(process gen.Process, cmd Cmd) (gen.PID, error) {
	return StartOn(process, process.Node().Name(), cmd)
}

// StartOn starts a command on node, in a session that belongs to the
// process. The process gets the command's output as Output messages, to
// acknowledge with Ack, and an Exited message at the end. It sends input
// with Write and CloseStdin, and controls the command with Signal and
// Resize. If the process goes away, the command is terminated. With an
// Image, it waits DefaultImageWait more, for the node to pull it.
func StartOn(process gen.Process, node gen.Atom, cmd Cmd) (gen.PID, error) {
	timeout := DefaultCallTimeout
	if cmd.Image != "" {
		timeout += int(DefaultImageWait / time.Second)
	}
	r, err := call(process, node, requestStart{Cmd: cmd}, timeout)
	return r.Session, err
}

// Ack acknowledges an Output, so the session sends more.
func Ack(process gen.Process, out Output) error {
	return process.Send(out.Session, messageAck{Bytes: len(out.Data)})
}

// Write sends input to a session's command.
func Write(process gen.Process, session gen.PID, data []byte) error {
	return process.Send(session, messageInput{Data: data})
}

// CloseStdin ends a session's input, once what was written is read. In a
// terminal, the command reads an end-of-file character (Ctrl-D).
func CloseStdin(process gen.Process, session gen.PID) error {
	return process.Send(session, messageCloseInput{})
}

// Resize sets the size of a session's terminal.
func Resize(process gen.Process, session gen.PID, rows, cols uint16) error {
	return process.Send(session, messageResize{Rows: rows, Cols: cols})
}

// Signal sends a signal ("INT", "TERM", "KILL", "HUP", "QUIT", "USR1",
// "USR2", "STOP", "CONT", "WINCH") to a session's command and the processes
// it started. The CRI can't signal a command in a container: in a terminal,
// INT and QUIT are written to it (^C and ^\), and a pod made from an image
// is stopped for TERM (killed after KillGrace) and killed at once for KILL;
// other signals are refused, in the node's log.
func Signal(process gen.Process, session gen.PID, name string) error {
	return process.Send(session, messageSignal{Name: strings.TrimPrefix(strings.ToUpper(name), "SIG")})
}

// List returns this node's sessions.
func List(process gen.Process) ([]SessionInfo, error) {
	return ListOn(process, process.Node().Name())
}

// ListOn returns node's sessions: all of them for a node in its Anything,
// otherwise the ones the caller's node started.
func ListOn(process gen.Process, node gen.Atom) ([]SessionInfo, error) {
	r, err := call(process, node, requestList{}, DefaultCallTimeout)
	return r.Sessions, err
}

func call(process gen.Process, node gen.Atom, request any, timeout int) (reply, error) {
	to := gen.ProcessID{Name: nameManager, Node: node}
	v, err := process.CallWithTimeout(to, request, timeout)
	if err != nil {
		if errors.Is(err, gen.ErrProcessUnknown) {
			return reply{}, ErrNotRunning
		}
		return reply{}, err
	}
	r, ok := v.(reply)
	if ok == false {
		return reply{}, fmt.Errorf("exec: unexpected reply %T", v)
	}
	msg := strings.TrimPrefix(r.Error, "exec: ")
	switch {
	case r.Denied:
		return r, fmt.Errorf("%w: %s", ErrAccessDenied, msg)
	case r.Unknown:
		return r, fmt.Errorf("%w: %s", ErrUnknownCommand, msg)
	case r.Error != "":
		return r, errors.New(r.Error)
	}
	return r, nil
}
