//go:build integration && linux

package cri

// Runs pods with containerd for real: pulls busybox, runs a pod and reads
// its logs, runs commands in a container, opens a shell in it with a
// terminal, lets a pod restart after it exits, maps a port on the bridge
// network and reaches it, and removes the pods. Needs Linux, containerd,
// runc and the CNI plugins; test/docker-compose.yml provides them:
//
//	docker compose -f test/docker-compose.yml run --rm test

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"ergo.services/ergo/gen"
)

const busybox = "docker.io/library/busybox:1.36"

// waitFor waits longer than eventually: images are pulled.
func waitFor(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for cond() == false {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func TestIntegration_Containerd(t *testing.T) {
	o := Options{
		RetryInterval: 500 * time.Millisecond,
		MaxBackoff:    2 * time.Second,
		StopTimeout:   2 * time.Second,
	}
	n := startNode(t, "itest@localhost", o)
	n.monitor(t)
	var rt RuntimeInfo
	waitFor(t, "containerd", 30*time.Second, func() bool {
		rt, _ = n.run(t, func(p gen.Process) any { i, _ := Runtime(p); return i }).(RuntimeInfo)
		return rt.Up
	})
	t.Logf("runtime: %s %s (CRI %s), events %v, conditions %+v", rt.Name, rt.Version, rt.APIVersion, rt.Events, rt.Conditions)

	// 1. Pull busybox.
	img, ok := n.run(t, func(p gen.Process) any {
		i, err := Pull(p, busybox)
		if err != nil {
			return err
		}
		return i
	}).(ImageInfo)
	if ok == false {
		t.Fatal("pull failed")
	}
	t.Logf("pulled %s (%s, %d bytes)", busybox, img.ID, img.Size)

	// 2. A pod that writes to stdout and stderr, and exits: its logs.
	n.mustRun(t, Pod{Name: "itest-logs", Containers: []Container{{
		Name: "c", Image: busybox, Command: []string{"sh", "-c", "echo to stdout; echo to stderr >&2; exit 2"},
	}}})
	info := n.waitState(t, "itest-logs", StateExited)
	if info.Containers[0].ExitCode != 2 {
		t.Errorf("exit code: %+v", info.Containers[0])
	}
	var lines []LogLine
	waitFor(t, "logs", 10*time.Second, func() bool {
		lines, _ = n.run(t, func(p gen.Process) any { l, _ := Logs(p, "itest-logs", "", 0); return l }).([]LogLine)
		return len(lines) == 2
	})
	got := map[string]string{}
	for _, l := range lines {
		got[l.Stream] = l.Text
	}
	if got["stdout"] != "to stdout" || got["stderr"] != "to stderr" {
		t.Errorf("logs: %+v", lines)
	}
	s := n.open(t, func(p gen.Process) (*Stream, error) { return Follow(p, "itest-logs", "c") })
	out, errs := readAll(t, s.Stdout), readAll(t, s.Stderr)
	if code, err := waitStream(t, s); code != 2 || err != nil {
		t.Errorf("follow: %d %v", code, err)
	}
	if o, e := <-out, <-errs; o != "to stdout\n" || e != "to stderr\n" {
		t.Errorf("follow: %q %q", o, e)
	}

	// 3. ExecSync in a running container.
	n.mustRun(t, Pod{Name: "itest-sh", Containers: []Container{{Name: "c", Image: busybox, Command: []string{"sleep", "3600"}}}})
	res, _ := n.run(t, func(p gen.Process) any {
		r, err := ExecSync(p, "itest-sh", "", []string{"sh", "-c", "echo hi; echo oops >&2; exit 3"}, 10*time.Second)
		if err != nil {
			return err
		}
		return r
	}).(Result)
	if string(res.Stdout) != "hi\n" || string(res.Stderr) != "oops\n" || res.ExitCode != 3 {
		t.Errorf("exec sync: %+v", res)
	}

	// 4. An interactive shell, with a terminal.
	s = n.open(t, func(p gen.Process) (*Stream, error) {
		return Exec(p, "itest-sh", "c", []string{"sh"}, StreamOptions{Stdin: true, TTY: true, Rows: 24, Cols: 80})
	})
	var screen strings.Builder
	output := make(chan struct{}, 64)
	done := make(chan struct{})
	go func() {
		defer close(done)
		buf := make([]byte, 4096)
		for {
			k, err := s.Stdout.Read(buf)
			screen.Write(buf[:k])
			output <- struct{}{}
			if err != nil {
				return
			}
		}
	}()
	expect := func(text string) {
		t.Helper()
		deadline := time.After(20 * time.Second)
		for {
			select {
			case <-output:
				if strings.Contains(screen.String(), text) {
					return
				}
			case <-deadline:
				t.Fatalf("no %q on the terminal: %q", text, screen.String())
			}
		}
	}
	write(t, s.Stdin, "echo $((6*7))\n")
	expect("42")
	if err := s.Resize(40, 120); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	write(t, s.Stdin, "stty size\n")
	expect("40 120")
	write(t, s.Stdin, "exit 5\n")
	if code, err := waitStream(t, s); code != 5 || err != nil {
		t.Errorf("shell: %d %v", code, err)
	}
	<-done

	// Without a terminal: input to output, until the input is closed.
	s = n.open(t, func(p gen.Process) (*Stream, error) {
		return Exec(p, "itest-sh", "c", []string{"cat"}, StreamOptions{Stdin: true})
	})
	out, errs = readAll(t, s.Stdout), readAll(t, s.Stderr)
	write(t, s.Stdin, "piped\n")
	if err := s.Stdin.Close(); err != nil {
		t.Fatal(err)
	}
	if code, err := waitStream(t, s); code != 0 || err != nil {
		t.Errorf("cat: %d %v", code, err)
	}
	if o := <-out; o != "piped\n" {
		t.Errorf("cat: %q", o)
	}
	<-errs

	// Attach to a container's main process.
	n.mustRun(t, Pod{Name: "itest-attach", Containers: []Container{{
		Name: "c", Image: busybox, Stdin: true, Command: []string{"sh", "-c", "read line; echo got $line; exit 4"},
	}}})
	s = n.open(t, func(p gen.Process) (*Stream, error) { return Attach(p, "itest-attach", "", StreamOptions{Stdin: true}) })
	out, errs = readAll(t, s.Stdout), readAll(t, s.Stderr)
	write(t, s.Stdin, "ping\n")
	if code, err := waitStream(t, s); code != 4 || err != nil {
		t.Errorf("attach: %d %v", code, err)
	}
	if o := <-out; strings.Contains(o, "got ping") == false {
		t.Errorf("attach: %q", o)
	}
	<-errs

	// With StdinOnce, closing the attached input closes the container's.
	n.mustRun(t, Pod{Name: "itest-once", Containers: []Container{{
		Name: "c", Image: busybox, Stdin: true, StdinOnce: true, Command: []string{"sh", "-c", "cat; echo eof; exit 6"},
	}}})
	s = n.open(t, func(p gen.Process) (*Stream, error) { return Attach(p, "itest-once", "", StreamOptions{Stdin: true}) })
	out, errs = readAll(t, s.Stdout), readAll(t, s.Stderr)
	write(t, s.Stdin, "once\n")
	if err := s.Stdin.Close(); err != nil {
		t.Fatal(err)
	}
	if code, err := waitStream(t, s); code != 6 || err != nil {
		t.Errorf("stdin once: %d %v", code, err)
	}
	if o := <-out; strings.Contains(o, "once\neof") == false {
		t.Errorf("stdin once: %q", o)
	}
	<-errs

	// 5. A pod restarts after it exits.
	n.mustRun(t, Pod{Name: "itest-restart", RestartPolicy: RestartOnFailure, Containers: []Container{{
		Name: "c", Image: busybox, Command: []string{"sh", "-c", "echo started; sleep 1; exit 1"},
	}}})
	nextOf[PodExited](t, n.events, func(e PodExited) bool { return e.Name == "itest-restart" && e.Code == 1 })
	nextOf[PodRestarting](t, n.events, func(e PodRestarting) bool { return e.Name == "itest-restart" })
	started := nextOf[PodStarted](t, n.events, func(e PodStarted) bool { return e.Info.Name == "itest-restart" })
	if started.Info.Restarts != 1 {
		t.Errorf("restarted: %+v", started.Info)
	}
	waitFor(t, "the restarted container's log", 10*time.Second, func() bool {
		l, _ := n.run(t, func(p gen.Process) any { l, _ := Logs(p, "itest-restart", "", 0); return l }).([]LogLine)
		return len(l) == 1 && l[0].Text == "started"
	})

	// containerd has an event stream: the exits came through it.
	rt, _ = n.run(t, func(p gen.Process) any { i, _ := Runtime(p); return i }).(RuntimeInfo)
	if rt.Events == false {
		t.Errorf("container events not followed: %+v", rt)
	}

	// 6. A port on the bridge network.
	web := n.mustRun(t, Pod{
		Name:  "itest-web",
		Ports: []Port{{Container: 80, Host: 8080}},
		Containers: []Container{{Name: "httpd", Image: busybox, Command: []string{"sh", "-c",
			"mkdir -p /www && echo hello from a pod > /www/index.html && exec httpd -f -p 80 -h /www"}}},
	})
	if web.IP == "" {
		t.Fatalf("no pod IP: %+v", web)
	}
	t.Logf("web pod at %s", web.IP)
	get := func(url string) (string, error) {
		c := http.Client{Timeout: 2 * time.Second}
		resp, err := c.Get(url)
		if err != nil {
			return "", err
		}
		defer resp.Body.Close() //nolint:errcheck // read to the end
		b, err := io.ReadAll(resp.Body)
		return string(b), err
	}
	waitFor(t, "the pod's address", 20*time.Second, func() bool {
		body, err := get("http://" + web.IP + ":80/")
		return err == nil && body == "hello from a pod\n"
	})
	host := hostAddress(t)
	waitFor(t, "the host port", 20*time.Second, func() bool {
		body, err := get(fmt.Sprintf("http://%s:8080/", host))
		return err == nil && body == "hello from a pod\n"
	})
	t.Logf("reached the pod on %s:8080", host)

	// 7. Remove the pods.
	for _, p := range n.list(t) {
		if err, _ := n.run(t, func(pr gen.Process) any { return Remove(pr, p.Name) }).(error); err != nil {
			t.Errorf("remove %s: %s", p.Name, err)
		}
	}
	if l := n.list(t); len(l) != 0 {
		t.Errorf("pods left: %+v", l)
	}
	// The runtime has none of this node's sandboxes left.
	c := caller{client: n.client(t), options: applyDefaults(o), node: n.Name()}
	if seen, err := c.sandboxes(); err != nil || len(seen) != 0 {
		t.Errorf("sandboxes left: %+v %v", seen, err)
	}
	if _, err := n.get(t, "itest-web"); errors.Is(err, ErrNotFound) == false {
		t.Errorf("get removed: %v", err)
	}
}

// hostAddress is an address of this host other than loopback.
func hostAddress(t *testing.T) string {
	t.Helper()
	ifaces, err := net.Interfaces()
	if err != nil {
		t.Fatal(err)
	}
	for _, i := range ifaces {
		if i.Name != "eth0" {
			continue
		}
		addrs, _ := i.Addrs()
		for _, a := range addrs {
			if ip, ok := a.(*net.IPNet); ok && ip.IP.To4() != nil {
				return ip.IP.String()
			}
		}
	}
	t.Fatal("no eth0 address")
	return ""
}

// client connects to the node's runtime, to look behind the application.
func (n *testNode) client(t *testing.T) *client {
	t.Helper()
	c, err := newClient(DefaultEndpoint)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.close(); err != nil {
			t.Error(err)
		}
	})
	return c
}
