// Command ops runs commands and shells on Ergo nodes through the exec
// application. One binary, several parts:
//
//	ops host     a node that runs commands for others (exec@<hostname>). It
//	             defines "uptime" and "disk" for every node, "top" (in a
//	             terminal) for ops@ only, and lets ops@ run anything. With
//	             -containers, it runs containerd's cri application too, with
//	             a pod "box" (busybox), and commands in containers.
//	ops monitor  a node that runs "uptime" on the hosts every few seconds.
//	             It may only run named commands: its one attempt at a
//	             shell line is refused.
//	ops shell    attach this terminal to a shell on a host, or in a
//	             container (-container pod/container) or a new pod from an
//	             image (-image).
//	ops run      run a command line on a host, streaming its output; in a
//	             container or an image too.
//	ops cmd      run a named command on a host.
//	ops list     list a host's sessions.
//
// Hosts are named exec@<host> and reached at <host>:15000.
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
	"golang.org/x/term"

	"github.com/paulgrammer/ergo/cri"
	"github.com/paulgrammer/ergo/exec"
)

const usage = `usage:
  ops host    [-containers]
  ops monitor -hosts exec@host-a,exec@host-b
  ops shell [-node exec@host-a] [-container pod/container | -image ref]
  ops run   [-node exec@host-a] [-container pod/container | -image ref] [-t] -- command [args...]
  ops cmd   [-node exec@host-a] [-t] name [args...]
  ops list  [-node exec@host-a]
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	mode, args := os.Args[1], os.Args[2:]
	fs := flag.NewFlagSet(mode, flag.ExitOnError)
	target := fs.String("node", "exec@host-a", "the host's node name")
	hosts := fs.String("hosts", "exec@host-a,exec@host-b", "hosts to watch (monitor)")
	tty := fs.Bool("t", false, "run in a terminal (run, cmd)")
	image := fs.String("image", "", "run in a new pod from this image (shell, run)")
	container := fs.String("container", "", "run in a running container, as pod/container or pod (shell, run)")
	containers := fs.Bool("containers", false, "run commands in containers too, with containerd (host)")
	verbose := fs.Bool("v", false, "show Ergo's logs")
	_ = fs.Parse(args) // ExitOnError: it exits rather than return an error

	switch mode {
	case "host":
		host(*verbose, *containers)
	case "monitor":
		monitor(strings.Split(*hosts, ","))
	case "shell", "run", "cmd", "list":
		where := exec.Cmd{Image: *image, Container: *container}
		os.Exit(client(mode, gen.Atom(*target), fs.Args(), where, *tty, *verbose))
	default:
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
}

// busybox is the image of the host's pod "box", and of its "date" command.
const busybox = "docker.io/library/busybox:1.36"

func host(verbose, containers bool) {
	hostname, _ := os.Hostname()
	options := exec.Options{
		Commands: map[string]exec.Command{
			"uptime": {Argv: []string{"uptime"}},
			"disk":   {Argv: []string{"df", "-h"}, Args: `/[A-Za-z0-9/._-]*`, MaxArgs: 1},
			"top": {
				Argv: []string{"top"}, TTY: true,
				Access: &exec.Access{Run: []string{"^ops@"}},
			},
		},
		// Root-equivalent for the user the node runs as: only ops@.
		Anything: &exec.Access{Run: []string{"^ops@"}},
		Shell:    []string{"/bin/bash", "-l"},
	}
	var apps []gen.ApplicationBehavior
	if containers {
		// cri keeps a pod "box" running, for -container box; exec runs
		// commands in it and in new pods from images.
		apps = append(apps, cri.CreateApp(cri.Options{
			Pods: []cri.Pod{{
				Name:       "box",
				Containers: []cri.Container{{Name: "busybox", Image: busybox, Command: []string{"sleep", "86400"}}},
			}},
		}))
		options.Containers = true
		// A named command in a pod of its own, for every node.
		options.Commands["date"] = exec.Command{Image: busybox, Argv: []string{"date", "-u"}}
	}
	node := startNode("exec@"+hostname, options, true, gen.LogLevelInfo, apps...)
	node.Wait()
}

// startNode starts a node with the exec application, after apps. Hosts
// accept connections; the others only reach out.
func startNode(name string, options exec.Options, accept bool, level gen.LogLevel, apps ...gen.ApplicationBehavior) gen.Node {
	nopt := gen.NodeOptions{Applications: append(apps, exec.CreateApp(options))}
	nopt.Log.Level = level
	nopt.Log.DefaultLogger.DisableBanner = !accept && level == gen.LogLevelDisabled
	nopt.Network.Cookie = "exec-example"
	if accept {
		nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "0.0.0.0", Port: 15000}}
	} else {
		nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "127.0.0.1", Port: 15000, PortRange: 100}}
	}
	node, err := ergo.StartNode(gen.Atom(name), nopt)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	return node
}

// route reaches exec@<host> at <host>:15000.
func route(node gen.Node, target gen.Atom) {
	host := target.Host()
	r := gen.NetworkRoute{Route: gen.Route{Host: host, Port: 15000}}
	if err := node.Network().AddRoute("^"+string(target)+"$", r, 10); err != nil {
		fmt.Fprintf(os.Stderr, "ops: route to %s: %s\n", target, err)
		os.Exit(1)
	}
}

// The monitor.

func monitor(hosts []string) {
	hostname, _ := os.Hostname()
	node := startNode("monitor@"+hostname, exec.Options{}, false, gen.LogLevelInfo)
	var targets []gen.Atom
	for _, h := range hosts {
		targets = append(targets, gen.Atom(h))
		route(node, gen.Atom(h))
	}
	_, err := node.Spawn(func() gen.ProcessBehavior { return &watcher{} }, gen.ProcessOptions{}, targets)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	node.Wait()
}

type watcher struct {
	act.Actor
	hosts []gen.Atom
	tried bool
}

type check struct{}

func (w *watcher) Init(args ...any) error {
	w.hosts = args[0].([]gen.Atom)
	_, err := w.SendAfter(w.PID(), check{}, 2*time.Second)
	return err
}

func (w *watcher) HandleMessage(from gen.PID, message any) error {
	for _, h := range w.hosts {
		r, err := exec.RunOn(w, h, exec.Cmd{Name: "uptime", Timeout: 5 * time.Second})
		if err != nil {
			w.Log().Warning("%s: %s", h, err)
			continue
		}
		w.Log().Info("%s:%s", h, strings.TrimRight(string(r.Stdout), "\n"))
	}
	if !w.tried && len(w.hosts) > 0 {
		// The monitor may run named commands, nothing else.
		w.tried = true
		_, err := exec.RunOn(w, w.hosts[0], exec.Cmd{Script: "cat /etc/shadow"})
		if errors.Is(err, exec.ErrAccessDenied) {
			w.Log().Info("as it should: %s", err)
		} else {
			w.Log().Error("a shell line wasn't refused: %v", err)
		}
	}
	_, err := w.SendAfter(w.PID(), check{}, 10*time.Second)
	return err // without the next check, stop rather than go quiet
}

// The client.

func client(mode string, target gen.Atom, args []string, where exec.Cmd, tty, verbose bool) int {
	hostname, _ := os.Hostname()
	level := gen.LogLevelDisabled
	if verbose {
		level = gen.LogLevelInfo
	}
	node := startNode("ops@"+hostname, exec.Options{}, false, level)
	defer node.Stop()
	route(node, target)

	if mode == "list" {
		return list(node, target)
	}

	cmd := exec.Cmd{TTY: tty, Image: where.Image, Container: where.Container}
	stdinTTY := term.IsTerminal(int(os.Stdin.Fd()))
	switch mode {
	case "shell":
		cmd.Shell = true
		cmd.TTY = stdinTTY // a terminal when this is one
	case "run":
		if len(args) == 0 {
			fmt.Fprint(os.Stderr, usage)
			return 2
		}
		cmd.Argv = args
	case "cmd":
		if len(args) == 0 {
			fmt.Fprint(os.Stderr, usage)
			return 2
		}
		cmd.Name, cmd.Args = args[0], args[1:]
	}
	if cmd.TTY && !stdinTTY {
		fmt.Fprintln(os.Stderr, "ops: -t needs a terminal")
		return 2
	}
	if cmd.TTY {
		cmd.Term = os.Getenv("TERM")
		if cols, rows, err := term.GetSize(int(os.Stdout.Fd())); err == nil {
			cmd.Rows, cmd.Cols = uint16(rows), uint16(cols)
		}
	}

	b := &bridge{target: target, cmd: cmd, started: make(chan error, 1), exited: make(chan int, 1)}
	pid, err := node.Spawn(func() gen.ProcessBehavior { return b }, gen.ProcessOptions{})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if err := <-b.started; err != nil {
		fmt.Fprintln(os.Stderr, "ops:", err)
		if errors.Is(err, exec.ErrAccessDenied) {
			return 126
		}
		return 1
	}

	if cmd.TTY {
		// Raw: every key goes to the remote terminal, Ctrl-C included.
		state, err := term.MakeRaw(int(os.Stdin.Fd()))
		if err == nil {
			defer func() { _ = term.Restore(int(os.Stdin.Fd()), state) }()
		}
		winch := make(chan os.Signal, 1)
		signal.Notify(winch, syscall.SIGWINCH)
		go func() {
			for range winch {
				if cols, rows, err := term.GetSize(int(os.Stdout.Fd())); err == nil {
					_ = node.Send(pid, resize{rows: uint16(rows), cols: uint16(cols)}) // fails only once the bridge is gone
				}
			}
		}()
	} else {
		// Without a terminal, Ctrl-C here interrupts the remote command.
		interrupt := make(chan os.Signal, 1)
		signal.Notify(interrupt, os.Interrupt, syscall.SIGTERM)
		go func() {
			for s := range interrupt {
				name := "INT"
				if s == syscall.SIGTERM {
					name = "TERM"
				}
				_ = node.Send(pid, sendSignal{name: name}) // fails only once the bridge is gone
			}
		}()
	}
	go func() {
		buf := make([]byte, 32<<10)
		for {
			n, err := os.Stdin.Read(buf)
			if n > 0 {
				if node.Send(pid, input{data: append([]byte(nil), buf[:n]...)}) != nil {
					return // the bridge is gone
				}
			}
			if err != nil {
				_ = node.Send(pid, input{eof: true})
				return
			}
		}
	}()
	return <-b.exited
}

func list(node gen.Node, target gen.Atom) int {
	done := make(chan int, 1)
	_, err := node.Spawn(func() gen.ProcessBehavior { return &lister{target: target, done: done} }, gen.ProcessOptions{})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return <-done
}

type lister struct {
	act.Actor
	target gen.Atom
	done   chan int
}

func (l *lister) Init(args ...any) error {
	return l.Send(l.PID(), struct{}{})
}

func (l *lister) HandleMessage(from gen.PID, message any) error {
	sessions, err := exec.ListOn(l, l.target)
	if err != nil {
		fmt.Fprintln(os.Stderr, "ops:", err)
		l.done <- 1
		return gen.TerminateReasonNormal
	}
	for _, s := range sessions {
		in := ""
		switch {
		case s.Image != "":
			in = "  (image " + s.Image + ")"
		case s.Container != "":
			in = "  (container " + s.Container + ")"
		}
		fmt.Printf("%-24s pid %-7d since %s  tty=%-5v %s%s\n", s.Caller.Node, s.OSPID, s.Started.Format(time.TimeOnly), s.TTY, s.Command, in)
	}
	l.done <- 0
	return gen.TerminateReasonNormal
}

// bridge connects this terminal to a session.
type bridge struct {
	act.Actor
	target  gen.Atom
	cmd     exec.Cmd
	session gen.PID
	started chan error
	exited  chan int
}

type input struct {
	data []byte
	eof  bool
}
type resize struct{ rows, cols uint16 }
type sendSignal struct{ name string }

func (b *bridge) Init(args ...any) error {
	return b.Send(b.PID(), struct{}{})
}

func (b *bridge) HandleMessage(from gen.PID, message any) error {
	switch m := message.(type) {
	case struct{}:
		s, err := exec.StartOn(b, b.target, b.cmd)
		b.session = s
		b.started <- err
		if err != nil {
			return gen.TerminateReasonNormal
		}
	case input:
		if m.eof {
			return b.check(exec.CloseStdin(b, b.session))
		}
		return b.check(exec.Write(b, b.session, m.data))
	case resize:
		return b.check(exec.Resize(b, b.session, m.rows, m.cols))
	case sendSignal:
		return b.check(exec.Signal(b, b.session, m.name))
	case exec.Output:
		out := os.Stdout
		if m.Stderr {
			out = os.Stderr
		}
		if _, err := out.Write(m.Data); err != nil {
			// Nobody reads the output (a closed pipe): stop the command.
			_ = exec.Signal(b, b.session, "TERM")
			b.exited <- 1
			return gen.TerminateReasonNormal
		}
		return b.check(exec.Ack(b, m))
	case exec.Exited:
		code := m.Code
		switch {
		case m.Error != "":
			fmt.Fprintf(os.Stderr, "\r\nops: %s\r\n", m.Error)
		case m.Signal != "":
			fmt.Fprintf(os.Stderr, "\r\nops: killed by SIG%s\r\n", m.Signal)
		}
		if code < 0 {
			code = 1
		}
		b.exited <- code
		return gen.TerminateReasonNormal
	}
	return nil
}

// check ends the bridge when the session can't be reached: it is gone, and
// its Exited won't come.
func (b *bridge) check(err error) error {
	if err == nil {
		return nil
	}
	fmt.Fprintf(os.Stderr, "\r\nops: lost the session: %s\r\n", err)
	b.exited <- 1
	return gen.TerminateReasonNormal
}
