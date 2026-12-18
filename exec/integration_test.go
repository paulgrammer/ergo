//go:build integration && linux

package exec

// Runs commands in containers with containerd for real: busybox's echo in a
// pod made from the image, with input, a timeout and KILL, then an
// interactive shell in a running pod, with a terminal. Needs Linux, containerd, runc and
// the CNI plugins; test/docker-compose.yml provides them:
//
//	docker compose -f test/docker-compose.yml run --rm test

import (
	"strings"
	"testing"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/gen"
	"github.com/paulgrammer/ergo/cri"
)

const busybox = "docker.io/library/busybox:1.36"

func TestIntegration_Containerd(t *testing.T) {
	port := freePort(t)
	nopt := gen.NodeOptions{Applications: []gen.ApplicationBehavior{
		cri.CreateApp(cri.Options{RetryInterval: 500 * time.Millisecond, StopTimeout: 2 * time.Second}),
		CreateApp(Options{Containers: true, KillGrace: time.Second}),
	}}
	nopt.Log.Level = gen.LogLevelError
	nopt.Log.DefaultLogger.DisableBanner = true
	nopt.Network.Cookie = "exec-test"
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "localhost", Port: port, PortRange: 1}}
	node, err := ergo.StartNode("exec-itest@localhost", nopt)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(node.Stop)
	x := newTester(t, node)
	self := node.Name()
	deadline := time.Now().Add(30 * time.Second)
	for {
		rt, _ := x.run(func(p gen.Process) any { i, _ := cri.Runtime(p); return i }).(cri.RuntimeInfo)
		if rt.Up {
			t.Logf("runtime: %s %s", rt.Name, rt.Version)
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("containerd isn't up: %+v", rt)
		}
		time.Sleep(200 * time.Millisecond)
	}

	// 1. A command in a pod made from busybox; the pod goes afterwards.
	r, err := x.runOn(self, Cmd{Image: busybox, Argv: []string{"echo", "hello from busybox"}, Timeout: 30 * time.Second})
	if err != nil || string(r.Stdout) != "hello from busybox\n" || r.Code != 0 {
		t.Fatalf("echo: %+v %v", r, err)
	}
	t.Logf("echo: %q in %s", r.Stdout, r.Duration)
	r, err = x.runOn(self, Cmd{Image: busybox, Script: "echo out; echo err >&2; exit 3", Timeout: 30 * time.Second})
	if err != nil || string(r.Stdout) != "out\n" || string(r.Stderr) != "err\n" || r.Code != 3 {
		t.Fatalf("script: %+v %v", r, err)
	}
	r, err = x.runOn(self, Cmd{Image: busybox, Argv: []string{"sleep", "60"}, Timeout: time.Second})
	if err != nil || r.TimedOut == false {
		t.Fatalf("timeout: %+v %v", r, err)
	}
	t.Logf("timeout: code %d, signal %q, after %s", r.Code, r.Signal, r.Duration)
	eventually(t, "the pods to be removed", func() bool {
		list, _ := x.run(func(p gen.Process) any { l, _ := cri.List(p); return l }).([]cri.PodInfo)
		return len(list) == 0
	})

	// 2. An interactive shell in a running pod.
	pod := cri.Pod{Name: "box", Containers: []cri.Container{{Name: "main", Image: busybox, Command: []string{"sleep", "3600"}}}}
	if err, _ := x.run(func(p gen.Process) any { _, err := cri.Run(p, pod); return err }).(error); err != nil {
		t.Fatal(err)
	}
	s := x.startOn(self, Cmd{Shell: true, Container: "box", Rows: 30, Cols: 90})
	// The terminal's first size comes once the stream is connected: ask
	// until it is set.
	x.waitOutput("# ", 10*time.Second)
	for i := 0; ; i++ {
		x.do(func(p gen.Process) error { return Write(p, s, []byte("stty size; echo $((6*7))\n")) })
		out := x.waitOutput("42", 10*time.Second)
		if strings.Contains(out, "30 90") {
			break
		}
		if i == 10 {
			t.Fatalf("terminal: %q", out)
		}
		time.Sleep(200 * time.Millisecond)
	}
	// A resize goes apart from the input: ask until it is set.
	x.do(func(p gen.Process) error { return Resize(p, s, 50, 120) })
	for i := 0; ; i++ {
		x.do(func(p gen.Process) error { return Write(p, s, []byte("stty size; echo $((7*8))\n")) })
		out := x.waitOutput("56", 10*time.Second)
		if strings.Contains(out, "50 120") {
			break
		}
		if i == 10 {
			t.Fatalf("resize: %q", out)
		}
		time.Sleep(200 * time.Millisecond)
	}
	// ^C interrupts the foreground command, and the shell goes on.
	x.do(func(p gen.Process) error { return Write(p, s, []byte("sleep 30; echo after\n")) })
	time.Sleep(500 * time.Millisecond)
	x.do(func(p gen.Process) error { return Signal(p, s, "INT") })
	x.do(func(p gen.Process) error { return Write(p, s, []byte("echo alive-$((2+2))\n")) })
	x.waitOutput("alive-4", 10*time.Second)
	x.do(func(p gen.Process) error { return Write(p, s, []byte("exit 5\n")) })
	if _, _, e := x.collect(10 * time.Second); e.Code != 5 {
		t.Errorf("exit 5: %+v", e)
	}
	// Input to a command without a terminal, ended with CloseStdin.
	s = x.startOn(self, Cmd{Container: "box/main", Argv: []string{"wc", "-c"}})
	x.do(func(p gen.Process) error {
		Write(p, s, []byte("12345"))
		return CloseStdin(p, s)
	})
	if out, _, e := x.collect(10 * time.Second); strings.TrimSpace(string(out)) != "5" || e.Code != 0 {
		t.Errorf("wc: %q %+v", out, e)
	}
	// A shell in a pod made from the image, with a terminal.
	s = x.startOn(self, Cmd{Shell: true, Image: busybox})
	x.do(func(p gen.Process) error { return Write(p, s, []byte("echo in-$((3*3))\n")) })
	x.waitOutput("in-9", 30*time.Second)
	x.do(func(p gen.Process) error { return Write(p, s, []byte("exit 2\n")) })
	if _, _, e := x.collect(10 * time.Second); e.Code != 2 {
		t.Errorf("image shell: %+v", e)
	}
	// Input to a command in a pod made from the image, without a terminal:
	// through an attach, while the output comes from the log.
	s = x.startOn(self, Cmd{Image: busybox, Argv: []string{"sh"}})
	x.do(func(p gen.Process) error { return Write(p, s, []byte("echo from-stdin; echo to-stderr >&2; exit 4\n")) })
	out2, errb, e := x.collect(30 * time.Second)
	if string(out2) != "from-stdin\n" || string(errb) != "to-stderr\n" || e.Code != 4 {
		t.Errorf("image stdin: %q %q %+v", out2, errb, e)
	}
	// Run with input to a command in a pod from the image: its end closes
	// the container's input.
	r, err = x.runOn(self, Cmd{Image: busybox, Argv: []string{"wc", "-c"}, Stdin: []byte("1234567"), Timeout: 30 * time.Second})
	if err != nil || strings.TrimSpace(string(r.Stdout)) != "7" || r.Code != 0 {
		t.Errorf("image stdin: %+v %v", r, err)
	}
	// A session's input, ended with CloseStdin.
	s = x.startOn(self, Cmd{Image: busybox, Argv: []string{"sh", "-c", "cat; echo eof"}})
	x.do(func(p gen.Process) error {
		if err := Write(p, s, []byte("abc\n")); err != nil {
			return err
		}
		return CloseStdin(p, s)
	})
	if out, _, e := x.collect(30 * time.Second); string(out) != "abc\neof\n" || e.Code != 0 {
		t.Errorf("CloseStdin: %q %+v", out, e)
	}
	// KILL kills at once, without the grace period (KillGrace is 1s, and
	// busybox sleep as PID 1 ignores SIGTERM).
	s = x.startOn(self, Cmd{Image: busybox, Argv: []string{"sleep", "60"}})
	time.Sleep(500 * time.Millisecond)
	start := time.Now()
	x.do(func(p gen.Process) error { return Signal(p, s, "KILL") })
	if _, _, e := x.collect(30 * time.Second); e.Signal != "KILL" || time.Since(start) > 900*time.Millisecond {
		t.Errorf("KILL: %+v after %s", e, time.Since(start))
	}
	t.Logf("KILL: ended after %s", time.Since(start))
	eventually(t, "the pods to be removed", func() bool {
		list, _ := x.run(func(p gen.Process) any { l, _ := cri.List(p); return l }).([]cri.PodInfo)
		return len(list) == 1 // box
	})
}
