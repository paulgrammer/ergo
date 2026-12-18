package cri

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
	"k8s.io/cri-streaming/pkg/streaming"
	remotecommandserver "k8s.io/cri-streaming/pkg/streaming/remotecommand"
	utilexec "k8s.io/utils/exec"
)

// fakeRuntime is a container runtime serving the CRI RuntimeService and
// ImageService over gRPC on a unix socket. It keeps sandboxes and
// containers in memory and records the calls; it can be told to fail a
// method, to say it isn't ready, to have no event stream, or to make a
// container exit.
//
// Its containers run scripts chosen by their command, and write CRI log
// files: "echo <words>" writes them and exits 0, "exit <code>" writes to
// stderr and exits with code, "repl" echoes what is written to it when
// attached ("exit <code>" ends it), anything else runs until stopped.
// Exec and Attach go through a real CRI streaming server
// (k8s.io/cri-streaming), with scripted processes: "echo", "cat", "exit
// <code>", "tty" (reports its terminal size and echoes its input) and
// "sleep".
type fakeRuntime struct {
	runtimeapi.UnimplementedRuntimeServiceServer
	runtimeapi.UnimplementedImageServiceServer

	socket string
	server *grpc.Server
	stream streaming.Server
	http   *http.Server

	mu          sync.Mutex
	calls       []fakeCall
	fail        map[string]error
	notReady    bool
	noEvents    bool
	next        int
	sandboxes   map[string]*fakeSandbox
	containers  map[string]*fakeContainer
	images      map[string]bool
	subscribers map[chan *runtimeapi.ContainerEventResponse]bool
	// onStatus runs, under the lock, before ContainerStatus answers for a
	// container, once.
	onStatus map[string]func(c *fakeContainer)
	// pullGate, if set, holds PullImage until it is closed or the call is
	// cancelled.
	pullGate chan struct{}
}

type fakeCall struct {
	method string
	req    proto.Message
}

type fakeSandbox struct {
	id      string
	config  *runtimeapi.PodSandboxConfig
	state   runtimeapi.PodSandboxState
	ip      string
	created time.Time
}

type fakeContainer struct {
	id         string
	sandbox    string
	config     *runtimeapi.ContainerConfig
	logPath    string
	state      runtimeapi.ContainerState
	exitCode   int32
	reason     string
	created    time.Time
	startedAt  time.Time
	finishedAt time.Time
	// done is closed when the container exits.
	done chan struct{}
	// input feeds a "repl" container; attached writers get its output.
	input    chan string
	attached []io.Writer
	// inputClosed is set once a StdinOnce container's input was closed.
	inputClosed bool
}

var errFake = status.Error(codes.Internal, "fake failure")

// newFakeRuntime starts a runtime on a socket in a short temporary
// directory: unix socket paths are limited to about 100 bytes, and
// t.TempDir() can be longer.
func newFakeRuntime(t *testing.T) *fakeRuntime {
	t.Helper()
	dir := tempDir(t)
	f := &fakeRuntime{
		socket:      filepath.Join(dir, "cri.sock"),
		fail:        map[string]error{},
		sandboxes:   map[string]*fakeSandbox{},
		containers:  map[string]*fakeContainer{},
		images:      map[string]bool{},
		subscribers: map[chan *runtimeapi.ContainerEventResponse]bool{},
		onStatus:    map[string]func(c *fakeContainer){},
	}
	f.serve(t)
	t.Cleanup(f.stop)
	return f
}

func (f *fakeRuntime) serve(t *testing.T) {
	t.Helper()
	l, err := net.Listen("unix", f.socket)
	if err != nil {
		t.Fatal(err)
	}
	s := grpc.NewServer()
	runtimeapi.RegisterRuntimeServiceServer(s, f)
	runtimeapi.RegisterImageServiceServer(s, f)
	f.server = s
	go s.Serve(l) //nolint:errcheck // ends with stop

	hl, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	config := streaming.DefaultConfig
	config.Addr = hl.Addr().String()
	config.BaseURL = &url.URL{Scheme: "http", Host: hl.Addr().String()}
	f.stream, err = streaming.NewServer(config, fakeStreams{f})
	if err != nil {
		t.Fatal(err)
	}
	f.http = &http.Server{Handler: f.stream, ReadHeaderTimeout: 10 * time.Second}
	go f.http.Serve(hl) //nolint:errcheck // ends with stop
}

func (f *fakeRuntime) stop() {
	f.server.Stop()
	_ = f.http.Close()
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.containers {
		if c.state == runtimeapi.ContainerState_CONTAINER_RUNNING {
			c.state = runtimeapi.ContainerState_CONTAINER_EXITED
			close(c.done)
		}
	}
}

func (f *fakeRuntime) endpoint() string { return "unix://" + f.socket }

// enter records a call and returns the failure set for its method.
func (f *fakeRuntime) enter(method string, req proto.Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, fakeCall{method: method, req: proto.Clone(req)})
	return f.fail[method]
}

func (f *fakeRuntime) setFail(method string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		delete(f.fail, method)
		return
	}
	f.fail[method] = err
}

func (f *fakeRuntime) set(change func(f *fakeRuntime)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change(f)
}

// called returns the requests of a method, in order.
func (f *fakeRuntime) called(method string) []proto.Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []proto.Message
	for _, c := range f.calls {
		if c.method == method {
			out = append(out, c.req)
		}
	}
	return out
}

func (f *fakeRuntime) count(method string) int { return len(f.called(method)) }

// last returns the last request of a method.
func last[T proto.Message](t *testing.T, f *fakeRuntime, method string) T {
	t.Helper()
	calls := f.called(method)
	if len(calls) == 0 {
		t.Fatalf("no %s call", method)
	}
	return calls[len(calls)-1].(T)
}

func (f *fakeRuntime) newID(prefix string) string {
	f.next++
	return fmt.Sprintf("%s%04d-0123456789abcdef", prefix, f.next)
}

// containerOf returns the running container of a pod, by name.
func (f *fakeRuntime) containerOf(pod, name string) (id string, ok bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.containers {
		if c.config.Labels[LabelPod] == pod && c.config.Metadata.Name == name && c.state == runtimeapi.ContainerState_CONTAINER_RUNNING {
			return c.id, true
		}
	}
	return "", false
}

// exit makes a running container exit with code.
func (f *fakeRuntime) exit(id string, code int32) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.exitLocked(id, code, "")
}

func (f *fakeRuntime) exitLocked(id string, code int32, reason string) {
	c, ok := f.containers[id]
	if ok == false || c.state != runtimeapi.ContainerState_CONTAINER_RUNNING {
		return
	}
	if reason == "" {
		reason = "Completed"
		if code != 0 {
			reason = "Error"
		}
	}
	c.state, c.exitCode, c.reason, c.finishedAt = runtimeapi.ContainerState_CONTAINER_EXITED, code, reason, time.Now()
	close(c.done)
	f.emitLocked(c, runtimeapi.ContainerEventType_CONTAINER_STOPPED_EVENT)
}

func (f *fakeRuntime) emitLocked(c *fakeContainer, t runtimeapi.ContainerEventType) {
	ev := &runtimeapi.ContainerEventResponse{ContainerId: c.id, ContainerEventType: t, CreatedAt: time.Now().UnixNano()}
	for ch := range f.subscribers {
		select {
		case ch <- ev:
		default:
		}
	}
}

// writeLog appends a CRI log line to a container's log file.
func (f *fakeRuntime) writeLog(c *fakeContainer, stream, tag, text string) {
	if c.logPath == "" {
		return
	}
	if err := os.MkdirAll(filepath.Dir(c.logPath), 0o755); err != nil {
		return
	}
	file, err := os.OpenFile(c.logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return
	}
	defer file.Close() //nolint:errcheck // a test's log file
	_, _ = fmt.Fprintf(file, "%s %s %s %s\n", time.Now().UTC().Format(time.RFC3339Nano), stream, tag, text)
}

// addSandbox makes a sandbox as an earlier run of the application would
// have left it, with a running container per name.
func (f *fakeRuntime) addSandbox(labels map[string]string, uid string, containers ...string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	id := f.newID("sb")
	f.sandboxes[id] = &fakeSandbox{
		id:      id,
		config:  &runtimeapi.PodSandboxConfig{Metadata: &runtimeapi.PodSandboxMetadata{Name: labels[LabelPod], Uid: uid, Namespace: DefaultNamespace}, Labels: labels},
		state:   runtimeapi.PodSandboxState_SANDBOX_READY,
		created: time.Now(),
	}
	for _, name := range containers {
		cl := maps.Clone(labels)
		cl[LabelContainer] = name
		cid := f.newID("ct")
		f.containers[cid] = &fakeContainer{
			id: cid, sandbox: id,
			config: &runtimeapi.ContainerConfig{Metadata: &runtimeapi.ContainerMetadata{Name: name}, Labels: cl, Image: &runtimeapi.ImageSpec{Image: "busybox"}},
			state:  runtimeapi.ContainerState_CONTAINER_RUNNING, created: time.Now(), startedAt: time.Now(),
			done: make(chan struct{}), input: make(chan string, 16),
		}
	}
	return id
}

func (f *fakeRuntime) sandboxCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.sandboxes)
}

func (f *fakeRuntime) hasSandbox(id string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.sandboxes[id]
	return ok
}

// RuntimeService

func (f *fakeRuntime) Version(ctx context.Context, req *runtimeapi.VersionRequest) (*runtimeapi.VersionResponse, error) {
	if err := f.enter("Version", req); err != nil {
		return nil, err
	}
	return &runtimeapi.VersionResponse{Version: "0.1.0", RuntimeName: "fake", RuntimeVersion: "1.0.0", RuntimeApiVersion: "v1"}, nil
}

func (f *fakeRuntime) Status(ctx context.Context, req *runtimeapi.StatusRequest) (*runtimeapi.StatusResponse, error) {
	if err := f.enter("Status", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	ready := &runtimeapi.RuntimeCondition{Type: runtimeapi.RuntimeReady, Status: f.notReady == false}
	if f.notReady {
		ready.Reason, ready.Message = "FakeNotReady", "told not to be"
	}
	return &runtimeapi.StatusResponse{Status: &runtimeapi.RuntimeStatus{Conditions: []*runtimeapi.RuntimeCondition{
		ready, {Type: runtimeapi.NetworkReady, Status: true},
	}}}, nil
}

func (f *fakeRuntime) RunPodSandbox(ctx context.Context, req *runtimeapi.RunPodSandboxRequest) (*runtimeapi.RunPodSandboxResponse, error) {
	if err := f.enter("RunPodSandbox", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	id := f.newID("sb")
	s := &fakeSandbox{id: id, config: req.GetConfig(), state: runtimeapi.PodSandboxState_SANDBOX_READY, created: time.Now()}
	if req.GetConfig().GetLinux().GetSecurityContext().GetNamespaceOptions().GetNetwork() != runtimeapi.NamespaceMode_NODE {
		s.ip = fmt.Sprintf("10.88.0.%d", f.next%250+2)
	}
	f.sandboxes[id] = s
	return &runtimeapi.RunPodSandboxResponse{PodSandboxId: id}, nil
}

func (f *fakeRuntime) StopPodSandbox(ctx context.Context, req *runtimeapi.StopPodSandboxRequest) (*runtimeapi.StopPodSandboxResponse, error) {
	if err := f.enter("StopPodSandbox", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sandboxes[req.GetPodSandboxId()]
	if ok == false {
		return nil, status.Error(codes.NotFound, "no such sandbox")
	}
	for _, c := range f.containers {
		if c.sandbox == s.id {
			f.exitLocked(c.id, 137, "Killed")
		}
	}
	s.state = runtimeapi.PodSandboxState_SANDBOX_NOTREADY
	return &runtimeapi.StopPodSandboxResponse{}, nil
}

func (f *fakeRuntime) RemovePodSandbox(ctx context.Context, req *runtimeapi.RemovePodSandboxRequest) (*runtimeapi.RemovePodSandboxResponse, error) {
	if err := f.enter("RemovePodSandbox", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	id := req.GetPodSandboxId()
	for cid, c := range f.containers {
		if c.sandbox == id {
			f.exitLocked(cid, 137, "Killed")
			delete(f.containers, cid)
		}
	}
	delete(f.sandboxes, id)
	return &runtimeapi.RemovePodSandboxResponse{}, nil
}

func (f *fakeRuntime) PodSandboxStatus(ctx context.Context, req *runtimeapi.PodSandboxStatusRequest) (*runtimeapi.PodSandboxStatusResponse, error) {
	if err := f.enter("PodSandboxStatus", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sandboxes[req.GetPodSandboxId()]
	if ok == false {
		return nil, status.Error(codes.NotFound, "no such sandbox")
	}
	return &runtimeapi.PodSandboxStatusResponse{Status: &runtimeapi.PodSandboxStatus{
		Id: s.id, Metadata: s.config.GetMetadata(), State: s.state, CreatedAt: s.created.UnixNano(),
		Network: &runtimeapi.PodSandboxNetworkStatus{Ip: s.ip}, Labels: s.config.GetLabels(),
	}}, nil
}

func matchLabels(selector, labels map[string]string) bool {
	for k, v := range selector {
		if labels[k] != v {
			return false
		}
	}
	return true
}

func (f *fakeRuntime) ListPodSandbox(ctx context.Context, req *runtimeapi.ListPodSandboxRequest) (*runtimeapi.ListPodSandboxResponse, error) {
	if err := f.enter("ListPodSandbox", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	out := &runtimeapi.ListPodSandboxResponse{}
	for _, s := range f.sandboxes {
		if matchLabels(req.GetFilter().GetLabelSelector(), s.config.GetLabels()) == false {
			continue
		}
		out.Items = append(out.Items, &runtimeapi.PodSandbox{Id: s.id, Metadata: s.config.GetMetadata(), State: s.state, Labels: s.config.GetLabels(), CreatedAt: s.created.UnixNano()})
	}
	return out, nil
}

func (f *fakeRuntime) CreateContainer(ctx context.Context, req *runtimeapi.CreateContainerRequest) (*runtimeapi.CreateContainerResponse, error) {
	if err := f.enter("CreateContainer", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sandboxes[req.GetPodSandboxId()]
	if ok == false || s.state != runtimeapi.PodSandboxState_SANDBOX_READY {
		return nil, status.Error(codes.NotFound, "no such sandbox, or not ready")
	}
	if f.images[req.GetConfig().GetImage().GetImage()] == false {
		return nil, status.Errorf(codes.NotFound, "no image %s", req.GetConfig().GetImage().GetImage())
	}
	id := f.newID("ct")
	c := &fakeContainer{id: id, sandbox: s.id, config: req.GetConfig(), state: runtimeapi.ContainerState_CONTAINER_CREATED, created: time.Now(), done: make(chan struct{}), input: make(chan string, 16)}
	if dir := s.config.GetLogDirectory(); dir != "" && req.GetConfig().GetLogPath() != "" {
		c.logPath = filepath.Join(dir, req.GetConfig().GetLogPath())
	}
	f.containers[id] = c
	return &runtimeapi.CreateContainerResponse{ContainerId: id}, nil
}

func (f *fakeRuntime) StartContainer(ctx context.Context, req *runtimeapi.StartContainerRequest) (*runtimeapi.StartContainerResponse, error) {
	if err := f.enter("StartContainer", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	c, ok := f.containers[req.GetContainerId()]
	if ok == false {
		return nil, status.Error(codes.NotFound, "no such container")
	}
	c.state, c.startedAt = runtimeapi.ContainerState_CONTAINER_RUNNING, time.Now()
	f.emitLocked(c, runtimeapi.ContainerEventType_CONTAINER_STARTED_EVENT)
	argv := append(append([]string(nil), c.config.GetCommand()...), c.config.GetArgs()...)
	go f.runMain(c, argv)
	return &runtimeapi.StartContainerResponse{}, nil
}

// runMain is a container's main process.
func (f *fakeRuntime) runMain(c *fakeContainer, argv []string) {
	name := ""
	if len(argv) > 0 {
		name = argv[0]
	}
	switch name {
	case "echo":
		f.writeLog(c, "stdout", "F", strings.Join(argv[1:], " "))
		f.exit(c.id, 0)
	case "exit":
		code, _ := strconv.Atoi(argv[1])
		f.writeLog(c, "stderr", "F", "exiting with "+argv[1])
		f.exit(c.id, int32(code))
	case "logs":
		// A partial line on stdout, a line on stderr, then the end of the
		// stdout line.
		f.writeLog(c, "stdout", "P", "a long ")
		f.writeLog(c, "stderr", "F", "an error")
		f.writeLog(c, "stdout", "F", "line")
		<-c.done
	case "repl":
		for {
			select {
			case line, ok := <-c.input:
				if ok == false {
					// Its input was closed (StdinOnce).
					f.exit(c.id, 0)
					return
				}
				if code, ok := strings.CutPrefix(line, "exit "); ok {
					n, _ := strconv.Atoi(code)
					f.exit(c.id, int32(n))
					return
				}
				f.mu.Lock()
				f.writeLog(c, "stdout", "F", "echo: "+line)
				for _, w := range c.attached {
					_, _ = fmt.Fprintf(w, "echo: %s\n", line)
				}
				f.mu.Unlock()
			case <-c.done:
				return
			}
		}
	default:
		<-c.done
	}
}

func (f *fakeRuntime) StopContainer(ctx context.Context, req *runtimeapi.StopContainerRequest) (*runtimeapi.StopContainerResponse, error) {
	if err := f.enter("StopContainer", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.containers[req.GetContainerId()]; ok == false {
		return nil, status.Error(codes.NotFound, "no such container")
	}
	f.exitLocked(req.GetContainerId(), 143, "Error")
	return &runtimeapi.StopContainerResponse{}, nil
}

func (f *fakeRuntime) RemoveContainer(ctx context.Context, req *runtimeapi.RemoveContainerRequest) (*runtimeapi.RemoveContainerResponse, error) {
	if err := f.enter("RemoveContainer", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if c, ok := f.containers[req.GetContainerId()]; ok {
		f.exitLocked(c.id, 137, "Killed")
		delete(f.containers, c.id)
	}
	return &runtimeapi.RemoveContainerResponse{}, nil
}

func (f *fakeRuntime) ListContainers(ctx context.Context, req *runtimeapi.ListContainersRequest) (*runtimeapi.ListContainersResponse, error) {
	if err := f.enter("ListContainers", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	out := &runtimeapi.ListContainersResponse{}
	filter := req.GetFilter()
	for _, c := range f.containers {
		if matchLabels(filter.GetLabelSelector(), c.config.GetLabels()) == false {
			continue
		}
		if filter.GetPodSandboxId() != "" && filter.GetPodSandboxId() != c.sandbox {
			continue
		}
		out.Containers = append(out.Containers, &runtimeapi.Container{
			Id: c.id, PodSandboxId: c.sandbox, Metadata: c.config.GetMetadata(), Image: c.config.GetImage(),
			State: c.state, Labels: c.config.GetLabels(), CreatedAt: c.created.UnixNano(),
		})
	}
	return out, nil
}

func (f *fakeRuntime) ContainerStatus(ctx context.Context, req *runtimeapi.ContainerStatusRequest) (*runtimeapi.ContainerStatusResponse, error) {
	if err := f.enter("ContainerStatus", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	c, ok := f.containers[req.GetContainerId()]
	if ok == false {
		return nil, status.Error(codes.NotFound, "no such container")
	}
	if hook := f.onStatus[c.id]; hook != nil {
		delete(f.onStatus, c.id)
		hook(c)
	}
	st := &runtimeapi.ContainerStatus{
		Id: c.id, Metadata: c.config.GetMetadata(), State: c.state, ExitCode: c.exitCode, Reason: c.reason,
		CreatedAt: c.created.UnixNano(), StartedAt: c.startedAt.UnixNano(), LogPath: c.logPath,
	}
	if c.finishedAt.IsZero() == false {
		st.FinishedAt = c.finishedAt.UnixNano()
	}
	return &runtimeapi.ContainerStatusResponse{Status: st}, nil
}

func (f *fakeRuntime) GetContainerEvents(req *runtimeapi.GetEventsRequest, s runtimeapi.RuntimeService_GetContainerEventsServer) error {
	if err := f.enter("GetContainerEvents", req); err != nil {
		return err
	}
	f.mu.Lock()
	if f.noEvents {
		f.mu.Unlock()
		return status.Error(codes.Unimplemented, "no events here")
	}
	ch := make(chan *runtimeapi.ContainerEventResponse, 64)
	f.subscribers[ch] = true
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		delete(f.subscribers, ch)
		f.mu.Unlock()
	}()
	// An event right away, so that the client knows the stream works.
	if err := s.Send(&runtimeapi.ContainerEventResponse{ContainerEventType: runtimeapi.ContainerEventType_CONTAINER_CREATED_EVENT}); err != nil {
		return err
	}
	for {
		select {
		case ev := <-ch:
			if err := s.Send(ev); err != nil {
				return err
			}
		case <-s.Context().Done():
			return nil
		}
	}
}

func (f *fakeRuntime) ExecSync(ctx context.Context, req *runtimeapi.ExecSyncRequest) (*runtimeapi.ExecSyncResponse, error) {
	if err := f.enter("ExecSync", req); err != nil {
		return nil, err
	}
	if _, err := f.running(req.GetContainerId()); err != nil {
		return nil, err
	}
	var stdout, stderr strings.Builder
	err := runScript(ctx, req.GetCmd(), strings.NewReader(""), nopCloser{&stdout}, nopCloser{&stderr}, false, nil)
	code := int32(0)
	if e, ok := err.(utilexec.ExitError); ok {
		code = int32(e.ExitStatus())
	} else if err != nil {
		return nil, err
	}
	return &runtimeapi.ExecSyncResponse{Stdout: []byte(stdout.String()), Stderr: []byte(stderr.String()), ExitCode: code}, nil
}

func (f *fakeRuntime) running(id string) (*fakeContainer, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	c, ok := f.containers[id]
	if ok == false || c.state != runtimeapi.ContainerState_CONTAINER_RUNNING {
		return nil, status.Error(codes.NotFound, "container not running")
	}
	return c, nil
}

func (f *fakeRuntime) Exec(ctx context.Context, req *runtimeapi.ExecRequest) (*runtimeapi.ExecResponse, error) {
	if err := f.enter("Exec", req); err != nil {
		return nil, err
	}
	if _, err := f.running(req.GetContainerId()); err != nil {
		return nil, err
	}
	return f.stream.GetExec(req)
}

func (f *fakeRuntime) Attach(ctx context.Context, req *runtimeapi.AttachRequest) (*runtimeapi.AttachResponse, error) {
	if err := f.enter("Attach", req); err != nil {
		return nil, err
	}
	if _, err := f.running(req.GetContainerId()); err != nil {
		return nil, err
	}
	return f.stream.GetAttach(req)
}

// ImageService

func (f *fakeRuntime) ImageStatus(ctx context.Context, req *runtimeapi.ImageStatusRequest) (*runtimeapi.ImageStatusResponse, error) {
	if err := f.enter("ImageStatus", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	ref := req.GetImage().GetImage()
	if f.images[ref] == false {
		return &runtimeapi.ImageStatusResponse{}, nil
	}
	return &runtimeapi.ImageStatusResponse{Image: &runtimeapi.Image{Id: "sha256:" + ref, RepoTags: []string{ref}, Size: 1234}}, nil
}

func (f *fakeRuntime) PullImage(ctx context.Context, req *runtimeapi.PullImageRequest) (*runtimeapi.PullImageResponse, error) {
	if err := f.enter("PullImage", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	gate := f.pullGate
	f.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.images[req.GetImage().GetImage()] = true
	return &runtimeapi.PullImageResponse{ImageRef: "sha256:" + req.GetImage().GetImage()}, nil
}

func (f *fakeRuntime) ListImages(ctx context.Context, req *runtimeapi.ListImagesRequest) (*runtimeapi.ListImagesResponse, error) {
	if err := f.enter("ListImages", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	out := &runtimeapi.ListImagesResponse{}
	for ref := range f.images {
		out.Images = append(out.Images, &runtimeapi.Image{Id: "sha256:" + ref, RepoTags: []string{ref}, Size: 1234})
	}
	return out, nil
}

// fakeStreams runs the scripted processes of Exec and Attach for the
// streaming server.
type fakeStreams struct {
	f *fakeRuntime
}

func (s fakeStreams) Exec(ctx context.Context, id string, cmd []string, in io.Reader, out, errw io.WriteCloser, tty bool, resize <-chan remotecommandserver.TerminalSize) error {
	return runScript(ctx, cmd, in, out, errw, tty, resize)
}

func (s fakeStreams) Attach(ctx context.Context, id string, in io.Reader, out, errw io.WriteCloser, tty bool, resize <-chan remotecommandserver.TerminalSize) error {
	f := s.f
	c, err := f.running(id)
	if err != nil {
		return err
	}
	f.mu.Lock()
	c.attached = append(c.attached, out)
	f.mu.Unlock()
	if in != nil {
		go func() {
			sc := bufio.NewScanner(in)
			for sc.Scan() {
				select {
				case c.input <- sc.Text():
				case <-c.done:
					return
				}
			}
			// The attach closed its input: with StdinOnce, so is the
			// container's.
			f.mu.Lock()
			defer f.mu.Unlock()
			if c.config.GetStdinOnce() && c.inputClosed == false {
				c.inputClosed = true
				close(c.input)
			}
		}()
	}
	select {
	case <-c.done:
	case <-ctx.Done():
	}
	f.mu.Lock()
	for i, w := range c.attached {
		if w == out {
			c.attached = append(c.attached[:i], c.attached[i+1:]...)
			break
		}
	}
	f.mu.Unlock()
	return nil
}

func (s fakeStreams) PortForward(ctx context.Context, id string, port int32, stream io.ReadWriteCloser) error {
	return fmt.Errorf("no port forwarding in the fake")
}

type nopCloser struct{ io.Writer }

func (nopCloser) Close() error { return nil }

// runScript runs a scripted process of Exec and ExecSync.
func runScript(ctx context.Context, cmd []string, in io.Reader, out, errw io.WriteCloser, tty bool, resize <-chan remotecommandserver.TerminalSize) error {
	if len(cmd) == 0 {
		return fmt.Errorf("no command")
	}
	switch cmd[0] {
	case "echo":
		_, _ = fmt.Fprintln(out, strings.Join(cmd[1:], " "))
		if errw != nil {
			_, _ = fmt.Fprintln(errw, "to stderr")
		}
		return nil
	case "cat":
		if in != nil {
			_, err := io.Copy(out, in)
			return err
		}
		return nil
	case "exit":
		code, _ := strconv.Atoi(cmd[1])
		if errw != nil {
			_, _ = fmt.Fprintln(errw, "exiting with", code)
		}
		return utilexec.CodeExitError{Err: fmt.Errorf("exit %d", code), Code: code}
	case "tty":
		if tty == false {
			return utilexec.CodeExitError{Err: fmt.Errorf("no tty"), Code: 2}
		}
		lines := make(chan string)
		go func() {
			defer close(lines)
			sc := bufio.NewScanner(in)
			for sc.Scan() {
				lines <- sc.Text()
			}
		}()
		for {
			select {
			case size, ok := <-resize:
				if ok == false {
					resize = nil
					continue
				}
				_, _ = fmt.Fprintf(out, "size %dx%d\r\n", size.Height, size.Width)
			case line, ok := <-lines:
				if ok == false || line == "quit" {
					return nil
				}
				_, _ = fmt.Fprintf(out, "tty: %s\r\n", line)
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	case "sleep":
		<-ctx.Done()
		return ctx.Err()
	}
	return utilexec.CodeExitError{Err: fmt.Errorf("unknown command %s", cmd[0]), Code: 127}
}
