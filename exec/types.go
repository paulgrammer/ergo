package exec

import (
	"time"

	"ergo.services/ergo/gen"
)

// Cmd says what to run. Give exactly one of Name, Argv, Script and Shell.
type Cmd struct {
	// Name is a command the node defines (Options.Commands), and Args the
	// arguments added to it, as its Args pattern allows.
	Name string
	Args []string

	// Argv, Script and Shell need the node's Options.Anything. Argv runs a
	// program; Script runs a line with the node's shell ("-c"); Shell runs
	// the shell itself, usually with TTY.
	Argv   []string
	Script string
	Shell  bool

	// Env is added to the environment, and Dir is the working directory.
	// Not for named commands.
	Env []string
	Dir string

	// Stdin is the input for Run. Sessions take theirs with Write.
	Stdin []byte

	// TTY runs the command in a terminal of Rows x Cols (default 24 x 80),
	// with TERM set to Term (default xterm-256color). Sessions only; stdout
	// and stderr then come together as stdout.
	TTY        bool
	Rows, Cols uint16
	Term       string

	// Timeout kills the command after this long. A named command's Timeout
	// is the most it can be.
	Timeout time.Duration

	// Lines makes each Output of a session end at a line break, so a line
	// never comes in two messages (unless it's longer than 32 KiB).
	Lines bool
	// Tag comes back in the session's Output, Exited and SessionInfo, to
	// tell sessions apart.
	Tag string
}

// Result is a finished Run.
type Result struct {
	// Code is the exit code, -1 when a signal ended the command.
	Code int
	// Signal ended the command ("KILL", "TERM"...), if one did.
	Signal string
	Stdout []byte
	Stderr []byte
	// Truncated: the command wrote more than Options.MaxOutput to a stream.
	Truncated bool
	// TimedOut: the command was killed at its time limit.
	TimedOut bool
	Duration time.Duration
}

// Output is a session's output, sent to the process that started it.
// Acknowledge each with Ack: a session stops reading the command's output
// when Options.Window bytes aren't acknowledged.
type Output struct {
	Session gen.PID
	Tag     string
	Stderr  bool
	Data    []byte
}

// Exited is a session's last message: the command ended, and all its output
// has been sent.
type Exited struct {
	Session gen.PID
	Tag     string
	// Code is the exit code, -1 when a signal ended the command.
	Code   int
	Signal string
	// Error says why the command didn't end on its own: "timed out".
	Error string
}

// SessionInfo describes a running session.
type SessionInfo struct {
	Session gen.PID
	Tag     string
	Caller  gen.PID
	Command string
	TTY     bool
	// OSPID is the command's process ID on the node.
	OSPID   int
	Started time.Time
}
