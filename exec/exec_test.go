package exec

import (
	"bytes"
	"errors"
	"strings"
	"syscall"
	"testing"
	"time"

	"ergo.services/ergo/gen"
)

func TestRun(t *testing.T) {
	node, _ := startNode(t, "run@localhost", Options{MaxOutput: 16, KillGrace: 500 * time.Millisecond})
	x := newTester(t, node)
	self := node.Name()

	r, err := x.runOn(self, Cmd{Argv: []string{"echo", "hello"}})
	if err != nil || string(r.Stdout) != "hello\n" || r.Code != 0 {
		t.Fatalf("echo: %+v %v", r, err)
	}
	r, err = x.runOn(self, Cmd{Script: "echo oops >&2; exit 3"})
	if err != nil || r.Code != 3 || string(r.Stderr) != "oops\n" {
		t.Fatalf("exit 3: %+v %v", r, err)
	}
	r, err = x.runOn(self, Cmd{Argv: []string{"cat"}, Stdin: []byte("in")})
	if err != nil || string(r.Stdout) != "in" {
		t.Fatalf("stdin: %+v %v", r, err)
	}
	r, err = x.runOn(self, Cmd{Script: "printf '%040d' 0"})
	if err != nil || len(r.Stdout) != 16 || r.Truncated == false {
		t.Fatalf("truncated: %+v %v", r, err)
	}
	start := time.Now()
	r, err = x.runOn(self, Cmd{Argv: []string{"sleep", "30"}, Timeout: 300 * time.Millisecond})
	if err != nil || r.TimedOut == false || r.Signal != "TERM" || time.Since(start) > 5*time.Second {
		t.Fatalf("timeout: %+v %v", r, err)
	}
	// A shell that ignores TERM is killed after the grace period.
	r, err = x.runOn(self, Cmd{Script: "trap '' TERM; sleep 30", Timeout: 300 * time.Millisecond})
	if err != nil || r.TimedOut == false || r.Signal != "KILL" {
		t.Fatalf("kill: %+v %v", r, err)
	}
	if _, err := x.runOn(self, Cmd{Argv: []string{"/no/such/program"}}); err == nil {
		t.Error("a missing program ran")
	}
	if _, err := x.runOn(self, Cmd{Argv: []string{"true"}, Script: "true"}); err == nil {
		t.Error("Argv and Script together were taken")
	}
	if _, err := x.runOn(self, Cmd{Shell: true, TTY: true}); err == nil {
		t.Error("Run took a terminal")
	}
}

func TestAccess(t *testing.T) {
	owner, port := startNode(t, "owner@localhost", Options{
		Commands: map[string]Command{
			"hello": {Argv: []string{"echo", "hello"}, Access: &Access{Run: []string{"^ops@"}}},
			"say":   {Argv: []string{"echo"}, Args: "[a-z]+", MaxArgs: 2},
			"open":  {Argv: []string{"true"}},
		},
		Anything: &Access{Run: []string{"^ops@"}},
	})
	ops := client(t, "ops@localhost", owner.Name(), port)
	web := client(t, "web@localhost", owner.Name(), port)
	on := owner.Name()

	if r, err := ops.runOn(on, Cmd{Name: "hello"}); err != nil || string(r.Stdout) != "hello\n" {
		t.Errorf("ops hello: %+v %v", r, err)
	}
	if _, err := web.runOn(on, Cmd{Name: "hello"}); errors.Is(err, ErrAccessDenied) == false {
		t.Errorf("web hello: %v", err)
	}
	if _, err := web.runOn(on, Cmd{Name: "open"}); err != nil {
		t.Errorf("web open: %v", err)
	}
	if _, err := web.runOn(on, Cmd{Argv: []string{"id"}}); errors.Is(err, ErrAccessDenied) == false {
		t.Errorf("web argv: %v", err)
	}
	if _, err := web.runOn(on, Cmd{Shell: true}); errors.Is(err, ErrAccessDenied) == false {
		t.Errorf("web shell: %v", err)
	}
	var pid gen.PID
	var err error
	web.run(func(p gen.Process) any { pid, err = StartOn(p, on, Cmd{Script: "id"}); return nil })
	if errors.Is(err, ErrAccessDenied) == false {
		t.Errorf("web start: %v %v", pid, err)
	}
	if r, err := ops.runOn(on, Cmd{Script: "echo $((1+2))"}); err != nil || string(r.Stdout) != "3\n" {
		t.Errorf("ops script: %+v %v", r, err)
	}
	if r, err := web.runOn(on, Cmd{Name: "say", Args: []string{"hi", "there"}}); err != nil || string(r.Stdout) != "hi there\n" {
		t.Errorf("say: %+v %v", r, err)
	}
	for _, args := range [][]string{{"a;b"}, {"$(id)"}, {"a", "b", "c"}, {""}} {
		if _, err := web.runOn(on, Cmd{Name: "say", Args: args}); err == nil {
			t.Errorf("say %q was taken", args)
		}
	}
	if _, err := web.runOn(on, Cmd{Name: "open", Args: []string{"x"}}); err == nil {
		t.Error("open took an argument")
	}
	if _, err := ops.runOn(on, Cmd{Name: "say", Dir: "/"}); err == nil {
		t.Error("a named command took a Dir")
	}
	if _, err := web.runOn(on, Cmd{Name: "nope"}); errors.Is(err, ErrUnknownCommand) == false {
		t.Errorf("unknown: %v", err)
	}
	if _, err := web.runOn("nobody@localhost", Cmd{Name: "open"}); err == nil {
		t.Error("an unreachable node answered")
	}
}

func TestSession_Stream(t *testing.T) {
	owner, port := startNode(t, "owner@localhost", Options{Anything: &Access{Run: []string{"^ops@"}}})
	ops := client(t, "ops@localhost", owner.Name(), port)

	s := ops.startOn(owner.Name(), Cmd{Argv: []string{"cat"}})
	ops.do(func(p gen.Process) error { return Write(p, s, []byte("hello\n")) })
	ops.waitOutput("hello\n", 5*time.Second)
	ops.do(func(p gen.Process) error {
		Write(p, s, []byte("bye"))
		return CloseStdin(p, s)
	})
	out, _, e := ops.collect(5 * time.Second)
	if string(out) != "bye" || e.Code != 0 || e.Session != s {
		t.Fatalf("cat: %q %+v", out, e)
	}

	// stdout and stderr apart, and the exit code.
	ops.startOn(owner.Name(), Cmd{Script: "echo out; echo err >&2; exit 7"})
	out, errb, e := ops.collect(5 * time.Second)
	if string(out) != "out\n" || string(errb) != "err\n" || e.Code != 7 {
		t.Fatalf("streams: %q %q %+v", out, errb, e)
	}
}

func TestSession_FlowControl(t *testing.T) {
	const window, total = 64 << 10, 1 << 20
	owner, port := startNode(t, "owner@localhost", Options{Window: window, Anything: &Access{Run: []string{"^ops@"}}})
	ops := client(t, "ops@localhost", owner.Name(), port)
	ops.ack.Store(false)

	ops.startOn(owner.Name(), Cmd{Script: "head -c 1048576 /dev/zero"})
	got := 0
	var held []Output
	quiet := time.After(time.Second)
wait:
	for {
		select {
		case m := <-ops.out:
			o := m.(Output)
			got += len(o.Data)
			held = append(held, o)
		case <-quiet:
			break wait
		}
	}
	if got == 0 || got > window {
		t.Fatalf("without acks: %d bytes, want 1..%d", got, window)
	}
	// Acknowledge what came, and the rest flows.
	ops.ack.Store(true)
	ops.do(func(p gen.Process) error {
		for _, o := range held {
			Ack(p, o)
		}
		return nil
	})
	out, _, e := ops.collect(30 * time.Second)
	if got+len(out) != total || e.Code != 0 {
		t.Fatalf("with acks: %d bytes in all, %+v", got+len(out), e)
	}
}

func TestSession_TTY(t *testing.T) {
	owner, port := startNode(t, "owner@localhost", Options{
		Shell:    []string{"/bin/sh"},
		Anything: &Access{Run: []string{"^ops@"}},
	})
	ops := client(t, "ops@localhost", owner.Name(), port)

	s := ops.startOn(owner.Name(), Cmd{Shell: true, TTY: true, Rows: 40, Cols: 100})
	ops.do(func(p gen.Process) error { return Write(p, s, []byte("stty size; tty; echo $((6*7))\n")) })
	out := ops.waitOutput("42", 5*time.Second)
	if strings.Contains(out, "40 100") == false || strings.Contains(out, "/dev/") == false {
		t.Errorf("terminal: %q", out)
	}
	ops.do(func(p gen.Process) error {
		Resize(p, s, 50, 120)
		return Write(p, s, []byte("stty size\n"))
	})
	ops.waitOutput("50 120", 5*time.Second)
	// Ctrl-D ends the shell.
	ops.do(func(p gen.Process) error { return CloseStdin(p, s) })
	if _, _, e := ops.collect(5 * time.Second); e.Code != 0 {
		t.Errorf("exit: %+v", e)
	}

	// Ctrl-C in a terminal interrupts the foreground command only.
	s = ops.startOn(owner.Name(), Cmd{Shell: true, TTY: true})
	ops.do(func(p gen.Process) error { return Write(p, s, []byte("sleep 30; echo after-$((1+1))\n")) })
	time.Sleep(300 * time.Millisecond)
	ops.do(func(p gen.Process) error { return Write(p, s, []byte{3}) })
	ops.do(func(p gen.Process) error { return Write(p, s, []byte("echo alive-$((2+2))\n")) })
	ops.waitOutput("alive-4", 5*time.Second)
	ops.do(func(p gen.Process) error { return Write(p, s, []byte("exit 5\n")) })
	if _, _, e := ops.collect(5 * time.Second); e.Code != 5 {
		t.Errorf("exit 5: %+v", e)
	}
}

func TestSession_SignalTimeoutAndLimits(t *testing.T) {
	node, _ := startNode(t, "sig@localhost", Options{MaxSessions: 2, KillGrace: 300 * time.Millisecond})
	x := newTester(t, node)
	self := node.Name()

	s := x.startOn(self, Cmd{Argv: []string{"sleep", "30"}})
	x.do(func(p gen.Process) error { return Signal(p, s, "sigint") })
	if _, _, e := x.collect(5 * time.Second); e.Signal != "INT" || e.Code != -1 {
		t.Errorf("INT: %+v", e)
	}

	x.startOn(self, Cmd{Argv: []string{"sleep", "30"}, Timeout: 200 * time.Millisecond})
	if _, _, e := x.collect(5 * time.Second); e.Error != "timed out" || e.Signal != "TERM" {
		t.Errorf("timeout: %+v", e)
	}

	x.startOn(self, Cmd{Argv: []string{"sleep", "30"}})
	x.startOn(self, Cmd{Argv: []string{"sleep", "30"}})
	var err error
	x.run(func(p gen.Process) any { _, err = Start(p, Cmd{Argv: []string{"true"}}); return nil })
	if err == nil || strings.Contains(err.Error(), "commands run already") == false {
		t.Errorf("MaxSessions: %v", err)
	}
	var list []SessionInfo
	x.run(func(p gen.Process) any { list, _ = List(p); return nil })
	if len(list) != 2 || list[0].OSPID == 0 || list[0].Command != "sleep 30" {
		t.Errorf("list: %+v", list)
	}
}

// When the caller goes away, the command and what it started end.
func TestSession_CallerGone(t *testing.T) {
	owner, port := startNode(t, "owner@localhost", Options{Anything: &Access{Run: []string{"^ops@"}}})
	ops := client(t, "ops@localhost", owner.Name(), port)
	admin := newTester(t, owner)

	ops.startOn(owner.Name(), Cmd{Script: "sleep 30 & sleep 31; wait"})
	var list []SessionInfo
	admin.run(func(p gen.Process) any { list, _ = List(p); return nil })
	if len(list) != 1 {
		t.Fatalf("list: %+v", list)
	}
	pgid := list[0].OSPID
	if err := syscall.Kill(-pgid, 0); err != nil {
		t.Fatalf("process group %d: %v", pgid, err)
	}
	ops.node.Kill(ops.pid)
	eventually(t, "the process group to end", func() bool { return syscall.Kill(-pgid, 0) != nil })
	eventually(t, "the session to end", func() bool {
		admin.run(func(p gen.Process) any { list, _ = List(p); return nil })
		return len(list) == 0
	})
}

// A command that leaves a process holding its output still ends its session.
func TestSession_LeftBehind(t *testing.T) {
	node, _ := startNode(t, "left@localhost", Options{})
	x := newTester(t, node)
	start := time.Now()
	x.startOn(node.Name(), Cmd{Script: "sleep 30 & echo started"})
	out, _, e := x.collect(10 * time.Second)
	if bytes.Contains(out, []byte("started")) == false || e.Code != 0 || time.Since(start) > 6*time.Second {
		t.Fatalf("%q %+v after %s", out, e, time.Since(start))
	}
}

func TestValidate(t *testing.T) {
	for _, o := range []Options{
		{Commands: map[string]Command{"x": {}}},
		{Commands: map[string]Command{"": {Argv: []string{"true"}}}},
		{Commands: map[string]Command{"x": {Argv: []string{"true"}, Args: "("}}},
		{Commands: map[string]Command{"x": {Argv: []string{"true"}, Access: &Access{Run: []string{"("}}}}},
		{Anything: &Access{Run: []string{"["}}},
	} {
		if validate(applyDefaults(o)) == nil {
			t.Errorf("valid: %+v", o)
		}
	}
	o := applyDefaults(Options{Commands: map[string]Command{"x": {Argv: []string{"true"}, Timeout: time.Second}}})
	if p, err := o.resolve(Cmd{Name: "x", Timeout: time.Hour}, "a@b", false); err != nil || p.timeout != time.Second {
		t.Errorf("a Cmd raised the command's Timeout: %+v %v", p, err)
	}
	if p, _ := o.resolve(Cmd{Name: "x", Timeout: time.Millisecond}, "a@b", false); p.timeout != time.Millisecond {
		t.Errorf("a Cmd couldn't lower the Timeout: %+v", p)
	}
	// Nil Anything: no other node, but this one.
	if _, err := o.resolve(Cmd{Argv: []string{"id"}}, "a@b", false); errors.Is(err, errDenied) == false {
		t.Errorf("remote argv: %v", err)
	}
	if _, err := o.resolve(Cmd{Argv: []string{"id"}}, "a@b", true); err != nil {
		t.Errorf("local argv: %v", err)
	}
}

// Commands get a small base environment, not the node's credentials.
func TestEnv(t *testing.T) {
	t.Setenv("EXEC_TEST_SECRET", "s3cret")
	node, _ := startNode(t, "env@localhost", Options{Env: []string{"FROM_OPTIONS=1"}})
	x := newTester(t, node)
	r, err := x.runOn(node.Name(), Cmd{Argv: []string{"env"}})
	if err != nil || strings.Contains(string(r.Stdout), "s3cret") || strings.Contains(string(r.Stdout), "PATH=") == false ||
		strings.Contains(string(r.Stdout), "FROM_OPTIONS=1") == false {
		t.Fatalf("base env: %q %v", r.Stdout, err)
	}
	all, _ := startNode(t, "envall@localhost", Options{InheritEnv: true})
	y := newTester(t, all)
	if r, err := y.runOn(all.Name(), Cmd{Argv: []string{"env"}}); err != nil || strings.Contains(string(r.Stdout), "s3cret") == false {
		t.Fatalf("InheritEnv: %q %v", r.Stdout, err)
	}
}

func TestSession_LinesTagAndInspect(t *testing.T) {
	node, _ := startNode(t, "lines@localhost", Options{})
	x := newTester(t, node)
	s := x.startOn(node.Name(), Cmd{
		Script: "printf aaa; sleep 0.3; printf 'bbb\\nccc'; sleep 0.3; printf 'ddd\\neee'",
		Lines:  true, Tag: "job-7",
	})

	info, err := node.Inspect(s)
	if err != nil || info["tag"] != "job-7" || info["pid"] == "" {
		t.Errorf("inspect session: %v %v", info, err)
	}
	var got []string
	for {
		switch m := (<-x.out).(type) {
		case Output:
			if m.Tag != "job-7" {
				t.Errorf("output tag %q", m.Tag)
			}
			got = append(got, string(m.Data))
			continue
		case Exited:
			if m.Tag != "job-7" || m.Code != 0 {
				t.Errorf("exited: %+v", m)
			}
		}
		break
	}
	// Whole lines; what's left at the end comes as it is.
	if strings.Join(got, "|") != "aaabbb\n|cccddd\n|eee" {
		t.Errorf("lines: %q", got)
	}
}

// A line longer than a chunk comes in pieces, and nothing is lost.
func TestSession_LongLine(t *testing.T) {
	node, _ := startNode(t, "long@localhost", Options{})
	x := newTester(t, node)
	x.startOn(node.Name(), Cmd{Script: "head -c 100000 /dev/zero | tr '\\0' a; echo; echo short", Lines: true})
	out, _, e := x.collect(10 * time.Second)
	if len(out) != 100007 || strings.HasSuffix(string(out), "a\nshort\n") == false || e.Code != 0 {
		t.Fatalf("%d bytes, %+v", len(out), e)
	}
}
