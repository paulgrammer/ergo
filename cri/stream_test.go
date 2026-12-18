package cri

import (
	"bufio"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"ergo.services/ergo/gen"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

// streamNode is a node with a pod "box" whose container "c" runs, and a
// pod "repl" with a container that echoes what it is sent.
func streamNode(t *testing.T) (*fakeRuntime, *testNode) {
	t.Helper()
	f := newFakeRuntime(t)
	f.set(func(f *fakeRuntime) { f.images["busybox"] = true })
	n := startNode(t, "stream@localhost", testOptions(t, f))
	n.waitRuntime(t)
	n.mustRun(t, Pod{Name: "box", Containers: []Container{{Name: "c", Image: "busybox"}}})
	n.mustRun(t, Pod{Name: "repl", Containers: []Container{{Name: "c", Image: "busybox", Command: []string{"repl"}, Stdin: true}}})
	return f, n
}

func (n *testNode) open(t *testing.T, f func(p gen.Process) (*Stream, error)) *Stream {
	t.Helper()
	var s *Stream
	err, _ := n.run(t, func(p gen.Process) any {
		var err error
		s, err = f(p)
		return err
	}).(error)
	if err != nil {
		t.Fatalf("open a stream: %s", err)
	}
	t.Cleanup(func() { _ = s.Close() }) // never fails
	return s
}

// readAll reads a stream's output to its end.
func readAll(t *testing.T, r io.Reader) <-chan string {
	t.Helper()
	out := make(chan string, 1)
	go func() {
		b, _ := io.ReadAll(r)
		out <- string(b)
	}()
	return out
}

func write(t *testing.T, w io.Writer, text string) {
	t.Helper()
	if _, err := io.WriteString(w, text); err != nil {
		t.Fatalf("write %q: %s", text, err)
	}
}

func waitStream(t *testing.T, s *Stream) (int, error) {
	t.Helper()
	select {
	case <-s.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("the stream didn't end")
	}
	return s.Wait()
}

func TestExecSync(t *testing.T) {
	f, n := streamNode(t)
	res, _ := n.run(t, func(p gen.Process) any {
		r, err := ExecSync(p, "box", "c", []string{"echo", "hello", "world"}, 5*time.Second)
		if err != nil {
			return err
		}
		return r
	}).(Result)
	if string(res.Stdout) != "hello world\n" || string(res.Stderr) != "to stderr\n" || res.ExitCode != 0 {
		t.Errorf("echo: %+v", res)
	}
	if req := last[*runtimeapi.ExecSyncRequest](t, f, "ExecSync"); req.GetTimeout() != 5 {
		t.Errorf("timeout: %v", req)
	}
	res, _ = n.run(t, func(p gen.Process) any {
		r, err := ExecSync(p, "box", "", []string{"exit", "4"}, 0)
		if err != nil {
			return err
		}
		return r
	}).(Result)
	if res.ExitCode != 4 {
		t.Errorf("exit: %+v", res)
	}
	err, _ := n.run(t, func(p gen.Process) any { _, err := ExecSync(p, "nope", "", []string{"echo"}, 0); return err }).(error)
	if errors.Is(err, ErrNotFound) == false {
		t.Errorf("unknown pod: %v", err)
	}
	err, _ = n.run(t, func(p gen.Process) any { _, err := ExecSync(p, "box", "other", []string{"echo"}, 0); return err }).(error)
	if errors.Is(err, ErrNotFound) == false {
		t.Errorf("unknown container: %v", err)
	}
}

func TestExec_Streams(t *testing.T) {
	_, n := streamNode(t)

	// stdin to stdout, until stdin is closed.
	s := n.open(t, func(p gen.Process) (*Stream, error) {
		return Exec(p, "box", "c", []string{"cat"}, StreamOptions{Stdin: true})
	})
	out := readAll(t, s.Stdout)
	errs := readAll(t, s.Stderr)
	if _, err := io.WriteString(s.Stdin, "one\ntwo\n"); err != nil {
		t.Fatal(err)
	}
	if err := s.Stdin.Close(); err != nil {
		t.Fatal(err)
	}
	if code, err := waitStream(t, s); code != 0 || err != nil {
		t.Errorf("cat: %d %v", code, err)
	}
	if got := <-out; got != "one\ntwo\n" {
		t.Errorf("cat output: %q", got)
	}
	<-errs

	// stdout and stderr apart, and the exit code.
	s = n.open(t, func(p gen.Process) (*Stream, error) {
		return Exec(p, "box", "", []string{"exit", "5"}, StreamOptions{})
	})
	if s.Stdin != nil {
		t.Error("stdin without StreamOptions.Stdin")
	}
	out, errs = readAll(t, s.Stdout), readAll(t, s.Stderr)
	if code, err := waitStream(t, s); code != 5 || err != nil {
		t.Errorf("exit: %d %v", code, err)
	}
	if o, e := <-out, <-errs; o != "" || e != "exiting with 5\n" {
		t.Errorf("exit output: %q %q", o, e)
	}

	// Close ends a command that doesn't end.
	s = n.open(t, func(p gen.Process) (*Stream, error) {
		return Exec(p, "box", "", []string{"sleep"}, StreamOptions{})
	})
	out, errs = readAll(t, s.Stdout), readAll(t, s.Stderr)
	time.Sleep(100 * time.Millisecond)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if code, err := waitStream(t, s); code != -1 || errors.Is(err, ErrClosed) == false {
		t.Errorf("closed: %d %v", code, err)
	}
	<-out
	<-errs

	// A container that doesn't run.
	err, _ := n.run(t, func(p gen.Process) any {
		_, err := Exec(p, "nope", "", []string{"cat"}, StreamOptions{})
		return err
	}).(error)
	if errors.Is(err, ErrNotFound) == false {
		t.Errorf("unknown pod: %v", err)
	}
}

func TestExec_TTY(t *testing.T) {
	_, n := streamNode(t)
	s := n.open(t, func(p gen.Process) (*Stream, error) {
		return Exec(p, "box", "c", []string{"tty"}, StreamOptions{Stdin: true, TTY: true, Rows: 24, Cols: 80})
	})
	if s.Stderr != nil {
		t.Error("stderr with a terminal")
	}
	lines := make(chan string, 16)
	go func() {
		sc := bufio.NewScanner(s.Stdout)
		for sc.Scan() {
			lines <- strings.TrimSuffix(sc.Text(), "\r")
		}
		close(lines)
	}()
	want := func(line string) {
		t.Helper()
		select {
		case got := <-lines:
			if got != line {
				t.Fatalf("got %q, want %q", got, line)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("no %q", line)
		}
	}
	want("size 24x80")
	if err := s.Resize(40, 120); err != nil {
		t.Fatal(err)
	}
	want("size 40x120")
	write(t, s.Stdin, "hello\n")
	want("tty: hello")
	write(t, s.Stdin, "quit\n")
	if code, err := waitStream(t, s); code != 0 || err != nil {
		t.Errorf("tty: %d %v", code, err)
	}
	if err := s.Resize(1, 1); err == nil {
		t.Error("resized an exited process")
	}
}

func TestAttach(t *testing.T) {
	_, n := streamNode(t)
	s := n.open(t, func(p gen.Process) (*Stream, error) {
		return Attach(p, "repl", "", StreamOptions{Stdin: true})
	})
	sc := bufio.NewScanner(s.Stdout)
	errs := readAll(t, s.Stderr)
	write(t, s.Stdin, "ping\n")
	if sc.Scan() == false || sc.Text() != "echo: ping" {
		t.Fatalf("attach: %q", sc.Text())
	}
	write(t, s.Stdin, "exit 9\n")
	for sc.Scan() {
	}
	if code, err := waitStream(t, s); code != 9 || err != nil {
		t.Errorf("attach exit: %d %v", code, err)
	}
	<-errs
}

func TestFollow(t *testing.T) {
	f, n := streamNode(t)
	n.mustRun(t, Pod{Name: "logs", Containers: []Container{{Name: "c", Image: "busybox", Command: []string{"logs"}}}})
	s := n.open(t, func(p gen.Process) (*Stream, error) { return Follow(p, "logs", "") })
	out, errs := bufio.NewReader(s.Stdout), readAll(t, s.Stderr)
	line, err := out.ReadString('\n')
	if err != nil || line != "a long line\n" {
		t.Fatalf("follow: %q %v", line, err)
	}
	id, _ := f.containerOf("logs", "c")
	f.exit(id, 3)
	rest, _ := io.ReadAll(out)
	if code, err := waitStream(t, s); code != 3 || err != nil || len(rest) != 0 {
		t.Errorf("follow end: %d %v %q", code, err, rest)
	}
	if e := <-errs; e != "an error\n" {
		t.Errorf("stderr: %q", e)
	}

	// A container that exited already is read to its end.
	n.mustRun(t, Pod{Name: "done", Containers: []Container{{Name: "c", Image: "busybox", Command: []string{"echo", "bye"}}}})
	n.waitState(t, "done", StateExited)
	s = n.open(t, func(p gen.Process) (*Stream, error) { return Follow(p, "done", "c") })
	o, e := readAll(t, s.Stdout), readAll(t, s.Stderr)
	if code, err := waitStream(t, s); code != 0 || err != nil {
		t.Errorf("follow exited: %d %v", code, err)
	}
	if got := <-o; got != "bye\n" {
		t.Errorf("follow exited: %q", got)
	}
	<-e
}

// TestFollow_ExitsBeforeTheFirstLook: a container that writes its log and
// exits between Follow's look for the file and its look at the container
// is read to its end all the same.
func TestFollow_ExitsBeforeTheFirstLook(t *testing.T) {
	f, n := streamNode(t)
	info := n.mustRun(t, Pod{Name: "quick", Containers: []Container{{Name: "c", Image: "busybox", Command: []string{"quiet"}}}})
	f.set(func(f *fakeRuntime) {
		f.onStatus[info.Containers[0].ID] = func(c *fakeContainer) {
			f.writeLog(c, "stdout", "F", "made it")
			f.exitLocked(c.id, 4, "Error")
		}
	})
	s := n.open(t, func(p gen.Process) (*Stream, error) { return Follow(p, "quick", "c") })
	o, e := readAll(t, s.Stdout), readAll(t, s.Stderr)
	if code, err := waitStream(t, s); code != 4 || err != nil {
		t.Errorf("follow: %d %v", code, err)
	}
	if got := <-o; got != "made it\n" {
		t.Errorf("follow: %q", got)
	}
	<-e
}

// TestAttach_StdinOnce: with StdinOnce, closing the attached stdin closes
// the container's; without it, the container keeps running.
func TestAttach_StdinOnce(t *testing.T) {
	f, n := streamNode(t)
	n.mustRun(t, Pod{Name: "once", Containers: []Container{{Name: "c", Image: "busybox", Command: []string{"repl"}, Stdin: true, StdinOnce: true}}})
	if cc := last[*runtimeapi.CreateContainerRequest](t, f, "CreateContainer").GetConfig(); cc.GetStdinOnce() == false || cc.GetStdin() == false {
		t.Errorf("config: %v", cc)
	}
	s := n.open(t, func(p gen.Process) (*Stream, error) {
		return Attach(p, "once", "", StreamOptions{Stdin: true})
	})
	sc := bufio.NewScanner(s.Stdout)
	errs := readAll(t, s.Stderr)
	write(t, s.Stdin, "ping\n")
	if sc.Scan() == false || sc.Text() != "echo: ping" {
		t.Fatalf("attach: %q", sc.Text())
	}
	if err := s.Stdin.Close(); err != nil {
		t.Fatal(err)
	}
	for sc.Scan() {
	}
	if code, err := waitStream(t, s); code != 0 || err != nil {
		t.Errorf("stdin once: %d %v", code, err)
	}
	<-errs
	n.waitState(t, "once", StateExited)

	// Without StdinOnce, the stream ends and the container runs on.
	s = n.open(t, func(p gen.Process) (*Stream, error) {
		return Attach(p, "repl", "", StreamOptions{Stdin: true})
	})
	sc = bufio.NewScanner(s.Stdout)
	errs = readAll(t, s.Stderr)
	write(t, s.Stdin, "ping\n")
	if sc.Scan() == false || sc.Text() != "echo: ping" {
		t.Fatalf("attach: %q", sc.Text())
	}
	if err := s.Stdin.Close(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	if got := n.mustGet(t, "repl"); got.State != StateRunning {
		t.Errorf("without StdinOnce: %+v", got)
	}
	_ = s.Close() // never fails
	<-errs

	// StdinOnce needs Stdin.
	_, err := n.runPod(t, Pod{Name: "bad", Containers: []Container{{Name: "c", Image: "busybox", StdinOnce: true}}})
	wantError(t, err, "StdinOnce needs Stdin")
}
