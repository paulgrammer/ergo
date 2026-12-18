package exec

import (
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/gen"
	"github.com/paulgrammer/ergo/cri"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

func tempDir(t *testing.T) string {
	t.Helper()
	// Short: unix socket paths are limited to about 100 bytes.
	dir, err := os.MkdirTemp("/tmp", "exec")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Error(err)
		}
	})
	return dir
}

// startCRINode starts a node with the cri application on a fake runtime,
// and exec with containers on. It runs a pod "app" with a container "main",
// for the commands run in a container.
func startCRINode(t *testing.T, name gen.Atom, options Options) (*tester, uint16, *fakeRuntime) {
	t.Helper()
	f := newFakeRuntime(t)
	options.Containers = true
	port := freePort(t)
	nopt := gen.NodeOptions{Applications: []gen.ApplicationBehavior{
		cri.CreateApp(cri.Options{
			Endpoint:      f.endpoint(),
			LogDir:        tempDir(t),
			StopTimeout:   time.Second,
			RetryInterval: 50 * time.Millisecond,
			CallTimeout:   5 * time.Second,
		}),
		CreateApp(options),
	}}
	nopt.Log.Level = gen.LogLevelError
	nopt.Log.DefaultLogger.DisableBanner = true
	nopt.Network.Cookie = "exec-test"
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "localhost", Port: port, PortRange: 1}}
	node, err := ergo.StartNode(name, nopt)
	if err != nil {
		t.Fatalf("start %s: %s", name, err)
	}
	t.Cleanup(node.Stop)
	// Before the node stops: cri doesn't answer the calls it gets as it
	// stops, and an errand would wait for its answer.
	t.Cleanup(func() { eventually(t, "the errands to end", func() bool { return errands(node) == 0 }) })
	x := newTester(t, node)
	pod := cri.Pod{Name: "app", Containers: []cri.Container{{Name: "main", Image: "busybox", Command: []string{"sleep"}}}}
	eventually(t, "the pod app", func() bool {
		err, _ := x.run(func(p gen.Process) any { _, err := cri.Run(p, pod); return err }).(error)
		return err == nil
	})
	return x, port, f
}

// errands counts the errand processes of a node.
func errands(node gen.Node) int {
	list, err := node.ProcessListShortInfo(1000, 1<<20, func(p gen.ProcessShortInfo) bool {
		return p.Behavior == "exec.errandProcess"
	})
	if err != nil {
		return -1
	}
	return len(list)
}

// pods are the pods of the node, but app.
func (x *tester) pods() []string {
	x.t.Helper()
	var names []string
	x.run(func(p gen.Process) any {
		list, _ := cri.List(p)
		for _, info := range list {
			if info.Name != "app" {
				names = append(names, info.Name)
			}
		}
		return nil
	})
	return names
}

func TestContainer_RunImage(t *testing.T) {
	x, _, f := startCRINode(t, "exec-cri-run@localhost", Options{MaxOutput: 4, KillGrace: time.Second})
	self := x.node.Name()

	r, err := x.runOn(self, Cmd{Image: "busybox", Argv: []string{"echo", "hi"}})
	if err != nil || string(r.Stdout) != "hi\n" || r.Code != 0 || r.Truncated {
		t.Fatalf("echo: %+v %v", r, err)
	}
	r, err = x.runOn(self, Cmd{Image: "busybox", Argv: []string{"exit", "3"}})
	if err != nil || r.Code != 3 || string(r.Stderr) != "exit" || r.Truncated == false {
		t.Fatalf("exit 3: %+v %v", r, err)
	}
	// Input goes through an attach, and its end closes the container's
	// (StdinOnce); output comes from the log.
	r, err = x.runOn(self, Cmd{Image: "busybox", Argv: []string{"repl"}, Stdin: []byte("ab\n")})
	if err != nil || string(r.Stdout) != "echo" || r.Truncated == false || r.Code != 0 {
		t.Fatalf("stdin: %+v %v", r, err)
	}
	cfg := last[*runtimeapi.CreateContainerRequest](t, f, "CreateContainer").GetConfig()
	if cfg.GetStdin() == false || cfg.GetStdinOnce() == false {
		t.Errorf("stdin config: %v", cfg)
	}
	// A session's input too, ended with CloseStdin.
	s := x.startOn(self, Cmd{Image: "busybox", Argv: []string{"repl"}})
	x.do(func(p gen.Process) error {
		if err := Write(p, s, []byte("ab\n")); err != nil {
			return err
		}
		return CloseStdin(p, s)
	})
	if out, _, e := x.collect(5 * time.Second); string(out) != "echo: ab\n" || e.Code != 0 {
		t.Fatalf("CloseStdin: %q %+v", out, e)
	}
	// KILL kills the pod at once; TERM gives it KillGrace.
	s = x.startOn(self, Cmd{Image: "busybox", Argv: []string{"sleep"}})
	x.do(func(p gen.Process) error { return Signal(p, s, "KILL") })
	if _, _, e := x.collect(5 * time.Second); e.Signal != "KILL" || e.Code != -1 {
		t.Fatalf("KILL: %+v", e)
	}
	if stop := last[*runtimeapi.StopContainerRequest](t, f, "StopContainer"); stop.GetTimeout() != 0 {
		t.Errorf("KILL waited %ds", stop.GetTimeout())
	}
	r, err = x.runOn(self, Cmd{Image: "busybox", Argv: []string{"sleep"}, Timeout: 200 * time.Millisecond})
	if err != nil || r.TimedOut == false || r.Signal != "TERM" || r.Code != -1 {
		t.Fatalf("timeout: %+v %v", r, err)
	}
	if stop := last[*runtimeapi.StopContainerRequest](t, f, "StopContainer"); stop.GetTimeout() != 1 {
		t.Errorf("TERM: a grace of %ds, want KillGrace", stop.GetTimeout())
	}
	eventually(t, "the pods to be removed", func() bool { return len(x.pods()) == 0 })

	run := last[*runtimeapi.CreateContainerRequest](t, f, "CreateContainer").GetConfig()
	if strings.Join(run.GetCommand(), " ") != "sleep" || run.GetImage().GetImage() != "busybox" {
		t.Errorf("container: %v", run)
	}
	if _, err := x.runOn(self, Cmd{Image: "busybox", Argv: []string{"true"}, TTY: true}); err == nil {
		t.Error("Run took a terminal")
	}
}

func TestContainer_Stream(t *testing.T) {
	const window, total = 64 << 10, 1 << 20
	x, _, _ := startCRINode(t, "exec-cri-stream@localhost", Options{Window: window})
	self := x.node.Name()

	s := x.startOn(self, Cmd{Container: "app/main", Argv: []string{"cat"}})
	x.do(func(p gen.Process) error { return Write(p, s, []byte("hello\n")) })
	x.waitOutput("hello\n", 5*time.Second)
	x.do(func(p gen.Process) error { return CloseStdin(p, s) })
	if _, _, e := x.collect(5 * time.Second); e.Code != 0 || e.Session != s {
		t.Fatalf("cat: %+v", e)
	}
	var list []SessionInfo
	s = x.startOn(self, Cmd{Container: "app", Argv: []string{"sleep"}, Tag: "t"})
	x.run(func(p gen.Process) any { list, _ = List(p); return nil })
	if len(list) != 1 || list[0].Container != "app" || list[0].OSPID != 0 || list[0].Tag != "t" {
		t.Errorf("list: %+v", list)
	}
	x.do(func(p gen.Process) error { return Signal(p, s, "TERM") }) // refused: no terminal
	time.Sleep(100 * time.Millisecond)
	x.run(func(p gen.Process) any { list, _ = List(p); return nil })
	if len(list) != 1 {
		t.Errorf("TERM ended a command in a container: %+v", list)
	}
	if err := x.node.Kill(s); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the session to end", func() bool {
		x.run(func(p gen.Process) any { list, _ = List(p); return nil })
		return len(list) == 0
	})

	// Without acks, the window's worth comes, then nothing.
	x.ack.Store(false)
	x.startOn(self, Cmd{Container: "app/main", Argv: []string{"head", "1048576"}})
	got := 0
	var held []Output
	quiet := time.After(time.Second)
wait:
	for {
		select {
		case m := <-x.out:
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
	x.ack.Store(true)
	x.do(func(p gen.Process) error {
		for _, o := range held {
			if err := Ack(p, o); err != nil {
				return err
			}
		}
		return nil
	})
	out, _, e := x.collect(30 * time.Second)
	if got+len(out) != total || e.Code != 0 {
		t.Fatalf("with acks: %d bytes in all, %+v", got+len(out), e)
	}

	// stdout and stderr apart, and the exit code.
	x.startOn(self, Cmd{Container: "app/main", Argv: []string{"exit", "7"}})
	out, errb, e := x.collect(5 * time.Second)
	if len(out) != 0 || string(errb) != "exiting with 7\n" || e.Code != 7 {
		t.Fatalf("exit 7: %q %q %+v", out, errb, e)
	}
	x.startOn(self, Cmd{Container: "app/main", Argv: []string{"sleep"}, Timeout: 200 * time.Millisecond})
	if _, _, e := x.collect(5 * time.Second); e.Error != "timed out" {
		t.Errorf("timeout: %+v", e)
	}
	var err error
	x.run(func(p gen.Process) any { _, err = Start(p, Cmd{Container: "nope", Argv: []string{"cat"}}); return nil })
	if err == nil || strings.Contains(err.Error(), "not found") == false {
		t.Errorf("no such pod: %v", err)
	}
}

func TestContainer_Shell(t *testing.T) {
	x, _, f := startCRINode(t, "exec-cri-shell@localhost", Options{})
	self := x.node.Name()

	// A Shell runs /bin/sh, in a terminal; the fake runs "shell" for it.
	x.startOn(self, Cmd{Shell: true, Container: "app"})
	if _, _, e := x.collect(5 * time.Second); e.Error == "" && e.Code != 127 {
		t.Errorf("/bin/sh in the fake: %+v", e)
	}
	ex := last[*runtimeapi.ExecRequest](t, f, "Exec")
	if strings.Join(ex.GetCmd(), " ") != "/bin/sh" || ex.GetTty() == false || ex.GetStdin() == false {
		t.Errorf("shell exec: %v", ex)
	}

	s := x.startOn(self, Cmd{Container: "app/main", Argv: []string{"shell"}, TTY: true, Rows: 40, Cols: 100})
	x.waitOutput("size 40x100", 5*time.Second)
	x.do(func(p gen.Process) error { return Resize(p, s, 50, 120) })
	x.waitOutput("size 50x120", 5*time.Second)
	x.do(func(p gen.Process) error { return Write(p, s, []byte("ls\n")) })
	x.waitOutput("sh: ls", 5*time.Second)
	x.do(func(p gen.Process) error { return Signal(p, s, "INT") })
	x.waitOutput("^C", 5*time.Second)
	x.do(func(p gen.Process) error { return Write(p, s, []byte("exit 5\n")) })
	if _, _, e := x.collect(5 * time.Second); e.Code != 5 {
		t.Errorf("exit 5: %+v", e)
	}
	// Ctrl-D ends it.
	s = x.startOn(self, Cmd{Container: "app/main", Argv: []string{"shell"}, TTY: true})
	x.waitOutput("size 24x80", 5*time.Second)
	x.do(func(p gen.Process) error { return CloseStdin(p, s) })
	if _, _, e := x.collect(5 * time.Second); e.Code != 0 {
		t.Errorf("Ctrl-D: %+v", e)
	}

	// An image's terminal: attached; TERM stops the pod.
	s = x.startOn(self, Cmd{Image: "busybox", Argv: []string{"repl"}, TTY: true})
	x.do(func(p gen.Process) error { return Write(p, s, []byte("hi\n")) })
	x.waitOutput("echo: hi", 5*time.Second)
	x.do(func(p gen.Process) error { return Signal(p, s, "TERM") })
	if _, _, e := x.collect(5 * time.Second); e.Signal != "TERM" {
		t.Errorf("TERM: %+v", e)
	}
	eventually(t, "the pod to be removed", func() bool { return len(x.pods()) == 0 })
	cfg := last[*runtimeapi.CreateContainerRequest](t, f, "CreateContainer").GetConfig()
	if cfg.GetTty() == false || cfg.GetStdin() == false || hasEnv(cfg.GetEnvs(), "TERM") == false {
		t.Errorf("image terminal: %v", cfg)
	}
}

func hasEnv(envs []*runtimeapi.KeyValue, key string) bool {
	for _, e := range envs {
		if e.GetKey() == key {
			return true
		}
	}
	return false
}

func TestContainer_Access(t *testing.T) {
	x, port, _ := startCRINode(t, "exec-cri-owner@localhost", Options{
		Commands: map[string]Command{
			"psql":  {Container: "app/main", Argv: []string{"echo", "psql"}, Access: &Access{Run: []string{"^exec-cri-ops@"}}},
			"hello": {Image: "docker.io/library/busybox", Argv: []string{"echo", "hello"}},
		},
		Anything: &Access{Run: []string{"^exec-cri-ops@"}},
		Images:   []string{"^docker.io/library/"},
	})
	on := x.node.Name()
	ops := client(t, "exec-cri-ops@localhost", on, port)
	web := client(t, "exec-cri-web@localhost", on, port)

	if r, err := ops.runOn(on, Cmd{Name: "psql"}); err != nil || strings.HasPrefix(string(r.Stdout), "psql\n") == false {
		t.Errorf("ops psql: %+v %v", r, err)
	}
	if _, err := web.runOn(on, Cmd{Name: "psql"}); errors.Is(err, ErrAccessDenied) == false {
		t.Errorf("web psql: %v", err)
	}
	if r, err := web.runOn(on, Cmd{Name: "hello"}); err != nil || string(r.Stdout) != "hello\n" {
		t.Errorf("web hello: %+v %v", r, err)
	}
	if _, err := web.runOn(on, Cmd{Name: "hello", Image: "docker.io/library/alpine"}); err == nil {
		t.Error("a named command's image was changed")
	}
	if _, err := web.runOn(on, Cmd{Container: "app", Argv: []string{"echo"}}); errors.Is(err, ErrAccessDenied) == false {
		t.Errorf("web container: %v", err)
	}
	if _, err := web.runOn(on, Cmd{Image: "docker.io/library/busybox", Argv: []string{"echo"}}); errors.Is(err, ErrAccessDenied) == false {
		t.Errorf("web image: %v", err)
	}
	if r, err := ops.runOn(on, Cmd{Image: "docker.io/library/busybox", Argv: []string{"echo", "ok"}}); err != nil || string(r.Stdout) != "ok\n" {
		t.Errorf("ops image: %+v %v", r, err)
	}
	if _, err := ops.runOn(on, Cmd{Image: "evil.io/busybox", Argv: []string{"echo"}}); errors.Is(err, ErrAccessDenied) == false {
		t.Errorf("ops image outside Images: %v", err)
	}
	// This node's own processes may run any image.
	if _, err := x.runOn(on, Cmd{Image: "evil.io/busybox", Argv: []string{"echo"}}); err != nil {
		t.Errorf("local image: %v", err)
	}
	if _, err := ops.runOn(on, Cmd{Container: "app", Argv: []string{"echo"}, Env: []string{"A=1"}}); err == nil {
		t.Error("a running container took an Env")
	}
	if _, err := ops.runOn(on, Cmd{Container: "app", Image: "busybox", Argv: []string{"echo"}}); err == nil {
		t.Error("Container and Image together were taken")
	}
	if _, err := ops.runOn(on, Cmd{Argv: []string{"echo"}, Privileged: true}); err == nil {
		t.Error("Privileged without an Image was taken")
	}

	// Without Options.Containers, no containers.
	plain, _ := startNode(t, "exec-cri-plain@localhost", Options{})
	y := newTester(t, plain)
	if _, err := y.runOn(plain.Name(), Cmd{Image: "busybox", Argv: []string{"echo"}}); err == nil || strings.Contains(err.Error(), "Options.Containers") == false {
		t.Errorf("containers off: %v", err)
	}
}

func TestContainer_Validate(t *testing.T) {
	for _, o := range []Options{
		{Commands: map[string]Command{"x": {Argv: []string{"true"}, Image: "busybox"}}}, // Containers off
		{Containers: true, Commands: map[string]Command{"x": {Argv: []string{"true"}, Image: "busybox", Container: "app"}}},
		{Containers: true, Commands: map[string]Command{"x": {Argv: []string{"true"}, Container: "app", Env: []string{"A=1"}}}},
		{Containers: true, Commands: map[string]Command{"x": {Argv: []string{"true"}, Container: "a/b/c"}}},
		{Containers: true, Commands: map[string]Command{"x": {Argv: []string{"true"}, Privileged: true}}},
		{Containers: true, Images: []string{"("}},
	} {
		if validate(applyDefaults(o)) == nil {
			t.Errorf("valid: %+v", o)
		}
	}
	o := applyDefaults(Options{Containers: true, Env: []string{"FROM_NODE=1"}})
	p, err := o.resolve(Cmd{Script: "id", Image: "busybox", Env: []string{"A=1"}, Dir: "/w"}, "a@b", true)
	if err != nil || strings.Join(p.argv, " ") != "/bin/sh -c id" || strings.Join(p.env, " ") != "A=1" || p.dir != "/w" {
		t.Errorf("image script: %+v %v", p, err)
	}
	p, err = o.resolve(Cmd{Shell: true, Container: "app/main"}, "a@b", true)
	if err != nil || p.tty == false || p.pod() != "app" || p.ctr() != "main" || len(p.env) != 0 {
		t.Errorf("container shell: %+v %v", p, err)
	}
}
