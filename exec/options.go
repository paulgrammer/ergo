package exec

import (
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"

	"ergo.services/ergo/gen"
)

// Options configures the application.
type Options struct {
	// Commands other nodes may run by name, each with its own Access.
	Commands map[string]Command

	// Anything lists the nodes that may run any command line, script or
	// shell here. Nil: no other node may (processes on this node always
	// may). This is root-equivalent for the user the node runs as: keep it
	// short.
	Anything *Access

	// Shell is the interactive shell, and runs Cmd.Script with "-c".
	// Default: $SHELL, else /bin/sh.
	Shell []string
	// Env is added to every command's environment, after the node's own.
	Env []string
	// InheritEnv gives commands the node's whole environment. By default
	// they get only BaseEnv's variables from it: a node's environment often
	// holds credentials (VAULT_TOKEN, AWS_SECRET_ACCESS_KEY...) that other
	// nodes' commands shouldn't see.
	InheritEnv bool

	// Window is how many bytes of output a session sends before the caller
	// acknowledges them with Ack. Default: DefaultWindow.
	Window int
	// MaxSessions limits the sessions and runs at once. Default:
	// DefaultMaxSessions.
	MaxSessions int
	// MaxOutput limits what Run collects from each of stdout and stderr; the
	// rest is dropped and Result.Truncated set. Default: DefaultMaxOutput.
	MaxOutput int
	// RunTimeout is a Run's time limit when neither the command nor the Cmd
	// gives one. Sessions have none by default. Default: DefaultRunTimeout.
	RunTimeout time.Duration
	// KillGrace is how long a command has to exit between SIGTERM and
	// SIGKILL. Default: DefaultKillGrace.
	KillGrace time.Duration

	// Radar reports the commands to the radar application (metrics on its
	// /metrics), which must run on the node too, listed before exec.
	Radar bool
}

// Command is a command other nodes run by name. They can't change it, only
// add the arguments Args allows.
type Command struct {
	// Argv is the program and its arguments.
	Argv []string
	// Args is a regular expression each argument a caller adds must match
	// in full. Empty: callers can't add arguments.
	Args string
	// MaxArgs limits the arguments a caller adds. Default: no limit.
	MaxArgs int
	// Dir is the working directory. Default: the node's.
	Dir string
	// Env is added to the environment.
	Env []string
	// Access lists the nodes that may run the command. Nil: every node that
	// can reach this one.
	Access *Access
	// Timeout limits each run of the command; a Cmd may only lower it.
	Timeout time.Duration
	// TTY lets callers run the command in a terminal.
	TTY bool
}

// Access lists node names, as regular expressions ("^ops@").
type Access struct {
	Run []string
}

func (a *Access) allows(node gen.Atom) bool {
	if a == nil {
		return false
	}
	for _, p := range a.Run {
		if ok, _ := regexp.MatchString(p, string(node)); ok {
			return true
		}
	}
	return false
}

func applyDefaults(o Options) Options {
	if len(o.Shell) == 0 {
		shell := os.Getenv("SHELL")
		if shell == "" {
			shell = "/bin/sh"
		}
		o.Shell = []string{shell}
	}
	if o.Window <= 0 {
		o.Window = DefaultWindow
	}
	if o.MaxSessions <= 0 {
		o.MaxSessions = DefaultMaxSessions
	}
	if o.MaxOutput <= 0 {
		o.MaxOutput = DefaultMaxOutput
	}
	if o.RunTimeout <= 0 {
		o.RunTimeout = DefaultRunTimeout
	}
	if o.KillGrace <= 0 {
		o.KillGrace = DefaultKillGrace
	}
	return o
}

func validate(o Options) error {
	check := func(what string, a *Access) error {
		if a == nil {
			return nil
		}
		for _, p := range a.Run {
			if _, err := regexp.Compile(p); err != nil {
				return fmt.Errorf("exec: %s: %w", what, err)
			}
		}
		return nil
	}
	if err := check("Anything", o.Anything); err != nil {
		return err
	}
	for name, c := range o.Commands {
		if name == "" {
			return errors.New("exec: a command has no name")
		}
		if len(c.Argv) == 0 || c.Argv[0] == "" {
			return fmt.Errorf("exec: command %q has no Argv", name)
		}
		if c.Args != "" {
			if _, err := regexp.Compile(c.Args); err != nil {
				return fmt.Errorf("exec: command %q: Args: %w", name, err)
			}
		}
		if err := check(fmt.Sprintf("command %q", name), c.Access); err != nil {
			return err
		}
	}
	return nil
}

// BaseEnv lists the variables commands get from the node's environment,
// unless Options.InheritEnv gives them all.
var BaseEnv = []string{"PATH", "HOME", "USER", "LOGNAME", "SHELL", "LANG", "LC_ALL", "LC_CTYPE", "TZ", "TMPDIR"}

func baseEnv() []string {
	env := []string{}
	for _, name := range BaseEnv {
		if v, ok := os.LookupEnv(name); ok {
			env = append(env, name+"="+v)
		}
	}
	return env
}

// plan is a Cmd resolved against the Options: what to run, and how.
type plan struct {
	label   string // for logs and List
	metric  string // the command label of metrics
	argv    []string
	dir     string
	env     []string
	stdin   []byte
	timeout time.Duration
	tty     bool
	lines   bool
	tag     string
	rows    uint16
	cols    uint16
}

// errDenied and errUnknown are told apart in the reply.
var (
	errDenied  = errors.New("denied")
	errUnknown = errors.New("unknown")
)

// refused is a refusal of kind errDenied or errUnknown.
type refused struct {
	kind error
	msg  string
}

func (r refused) Error() string { return r.msg }
func (r refused) Unwrap() error { return r.kind }

func refuse(kind error, format string, args ...any) error {
	return refused{kind: kind, msg: fmt.Sprintf(format, args...)}
}

// resolve checks c against the options for a caller on node (local: on this
// node) and returns what to run.
func (o Options) resolve(c Cmd, node gen.Atom, local bool) (plan, error) {
	kinds := 0
	for _, set := range []bool{c.Name != "", len(c.Argv) > 0, c.Script != "", c.Shell} {
		if set {
			kinds++
		}
	}
	if kinds != 1 {
		return plan{}, errors.New("exec: give exactly one of Name, Argv, Script and Shell")
	}
	p := plan{metric: metricCommand(c), dir: c.Dir, timeout: c.Timeout, tty: c.TTY, lines: c.Lines, tag: c.Tag, rows: c.Rows, cols: c.Cols, stdin: c.Stdin}
	env := baseEnv()
	if o.InheritEnv {
		env = os.Environ()
	}
	env = append(env, o.Env...)

	if c.Name != "" {
		cmd, ok := o.Commands[c.Name]
		if ok == false {
			return plan{}, refuse(errUnknown, "exec: no command named %q", c.Name)
		}
		if local == false && cmd.Access != nil && cmd.Access.allows(node) == false {
			return plan{}, refuse(errDenied, "exec: %s may not run %q", node, c.Name)
		}
		if c.Dir != "" || len(c.Env) > 0 {
			return plan{}, fmt.Errorf("exec: %q: a named command's Dir and Env are its own", c.Name)
		}
		if c.TTY && cmd.TTY == false {
			return plan{}, fmt.Errorf("exec: %q doesn't run in a terminal", c.Name)
		}
		if len(c.Args) > 0 {
			if cmd.Args == "" {
				return plan{}, fmt.Errorf("exec: %q takes no arguments", c.Name)
			}
			if cmd.MaxArgs > 0 && len(c.Args) > cmd.MaxArgs {
				return plan{}, fmt.Errorf("exec: %q takes at most %d arguments", c.Name, cmd.MaxArgs)
			}
			re := regexp.MustCompile("^(?:" + cmd.Args + ")$")
			for _, a := range c.Args {
				if re.MatchString(a) == false {
					return plan{}, fmt.Errorf("exec: %q: argument %q isn't allowed", c.Name, a)
				}
			}
		}
		p.label = strings.Join(append([]string{c.Name}, c.Args...), " ")
		p.argv = append(slices.Clone(cmd.Argv), c.Args...)
		p.dir = cmd.Dir
		p.env = append(env, cmd.Env...)
		if cmd.Timeout > 0 && (p.timeout <= 0 || p.timeout > cmd.Timeout) {
			p.timeout = cmd.Timeout
		}
	} else {
		if local == false && o.Anything.allows(node) == false {
			return plan{}, refuse(errDenied, "exec: %s may only run named commands here", node)
		}
		if len(c.Args) > 0 {
			return plan{}, errors.New("exec: Args are for named commands")
		}
		switch {
		case len(c.Argv) > 0:
			p.argv = slices.Clone(c.Argv)
		case c.Script != "":
			p.argv = append(slices.Clone(o.Shell), "-c", c.Script)
		default:
			p.argv = slices.Clone(o.Shell)
		}
		p.label = strings.Join(p.argv, " ")
		if c.Shell {
			p.label = "shell (" + p.label + ")"
		}
		p.env = append(env, c.Env...)
	}
	if p.tty {
		term := c.Term
		if term == "" {
			term = "xterm-256color"
		}
		p.env = append(p.env, "TERM="+term)
		if p.rows == 0 || p.cols == 0 {
			p.rows, p.cols = 24, 80
		}
	}
	return p, nil
}
