package csi

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

// fakeRuntime is a container runtime serving the CRI RuntimeService and
// ImageService over gRPC on a unix socket, for the cri application that
// runs the plugins with an Image. It keeps sandboxes and containers in
// memory and records the calls; its containers run until stopped. It is the
// part of cri's own fake (cri/fake_test.go) that pods need, without the
// streams and the logs.
type fakeRuntime struct {
	runtimeapi.UnimplementedRuntimeServiceServer
	runtimeapi.UnimplementedImageServiceServer

	socket string
	server *grpc.Server

	mu         sync.Mutex
	calls      []fakeCall
	next       int
	sandboxes  map[string]*fakeSandbox
	containers map[string]*fakeContainer
	images     map[string]bool
}

type fakeSandbox struct {
	id      string
	config  *runtimeapi.PodSandboxConfig
	state   runtimeapi.PodSandboxState
	created time.Time
}

type fakeContainer struct {
	id        string
	sandbox   string
	config    *runtimeapi.ContainerConfig
	state     runtimeapi.ContainerState
	exitCode  int32
	created   time.Time
	startedAt time.Time
	finished  time.Time
}

func newFakeRuntime(t *testing.T) *fakeRuntime {
	t.Helper()
	f := &fakeRuntime{
		socket:     filepath.Join(tempDir(t), "cri.sock"),
		sandboxes:  map[string]*fakeSandbox{},
		containers: map[string]*fakeContainer{},
		images:     map[string]bool{},
	}
	l, err := net.Listen("unix", f.socket)
	if err != nil {
		t.Fatal(err)
	}
	f.server = grpc.NewServer()
	runtimeapi.RegisterRuntimeServiceServer(f.server, f)
	runtimeapi.RegisterImageServiceServer(f.server, f)
	go f.server.Serve(l) //nolint:errcheck // ends with Stop
	t.Cleanup(f.server.Stop)
	return f
}

func (f *fakeRuntime) endpoint() string { return "unix://" + f.socket }

func (f *fakeRuntime) enter(method string, req proto.Message) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, fakeCall{method: method, req: proto.Clone(req)})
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

func (f *fakeRuntime) sandboxCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.sandboxes)
}

func (f *fakeRuntime) newID(prefix string) string {
	f.next++
	return fmt.Sprintf("%s%04d-0123456789abcdef", prefix, f.next)
}

func (f *fakeRuntime) exitLocked(c *fakeContainer, code int32) {
	if c.state == runtimeapi.ContainerState_CONTAINER_RUNNING {
		c.state, c.exitCode, c.finished = runtimeapi.ContainerState_CONTAINER_EXITED, code, time.Now()
	}
}

func (f *fakeRuntime) Version(ctx context.Context, req *runtimeapi.VersionRequest) (*runtimeapi.VersionResponse, error) {
	f.enter("Version", req)
	return &runtimeapi.VersionResponse{Version: "0.1.0", RuntimeName: "fake", RuntimeVersion: "1.0.0", RuntimeApiVersion: "v1"}, nil
}

func (f *fakeRuntime) Status(ctx context.Context, req *runtimeapi.StatusRequest) (*runtimeapi.StatusResponse, error) {
	f.enter("Status", req)
	return &runtimeapi.StatusResponse{Status: &runtimeapi.RuntimeStatus{Conditions: []*runtimeapi.RuntimeCondition{
		{Type: runtimeapi.RuntimeReady, Status: true}, {Type: runtimeapi.NetworkReady, Status: true},
	}}}, nil
}

func (f *fakeRuntime) RunPodSandbox(ctx context.Context, req *runtimeapi.RunPodSandboxRequest) (*runtimeapi.RunPodSandboxResponse, error) {
	f.enter("RunPodSandbox", req)
	f.mu.Lock()
	defer f.mu.Unlock()
	id := f.newID("sb")
	f.sandboxes[id] = &fakeSandbox{id: id, config: req.GetConfig(), state: runtimeapi.PodSandboxState_SANDBOX_READY, created: time.Now()}
	return &runtimeapi.RunPodSandboxResponse{PodSandboxId: id}, nil
}

func (f *fakeRuntime) StopPodSandbox(ctx context.Context, req *runtimeapi.StopPodSandboxRequest) (*runtimeapi.StopPodSandboxResponse, error) {
	f.enter("StopPodSandbox", req)
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sandboxes[req.GetPodSandboxId()]
	if ok == false {
		return nil, status.Error(codes.NotFound, "no such sandbox")
	}
	for _, c := range f.containers {
		if c.sandbox == s.id {
			f.exitLocked(c, 137)
		}
	}
	s.state = runtimeapi.PodSandboxState_SANDBOX_NOTREADY
	return &runtimeapi.StopPodSandboxResponse{}, nil
}

func (f *fakeRuntime) RemovePodSandbox(ctx context.Context, req *runtimeapi.RemovePodSandboxRequest) (*runtimeapi.RemovePodSandboxResponse, error) {
	f.enter("RemovePodSandbox", req)
	f.mu.Lock()
	defer f.mu.Unlock()
	id := req.GetPodSandboxId()
	for cid, c := range f.containers {
		if c.sandbox == id {
			delete(f.containers, cid)
		}
	}
	delete(f.sandboxes, id)
	return &runtimeapi.RemovePodSandboxResponse{}, nil
}

func (f *fakeRuntime) PodSandboxStatus(ctx context.Context, req *runtimeapi.PodSandboxStatusRequest) (*runtimeapi.PodSandboxStatusResponse, error) {
	f.enter("PodSandboxStatus", req)
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sandboxes[req.GetPodSandboxId()]
	if ok == false {
		return nil, status.Error(codes.NotFound, "no such sandbox")
	}
	return &runtimeapi.PodSandboxStatusResponse{Status: &runtimeapi.PodSandboxStatus{
		Id: s.id, Metadata: s.config.GetMetadata(), State: s.state, CreatedAt: s.created.UnixNano(),
		Network: &runtimeapi.PodSandboxNetworkStatus{}, Labels: s.config.GetLabels(),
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
	f.enter("ListPodSandbox", req)
	f.mu.Lock()
	defer f.mu.Unlock()
	out := &runtimeapi.ListPodSandboxResponse{}
	for _, s := range f.sandboxes {
		if matchLabels(req.GetFilter().GetLabelSelector(), s.config.GetLabels()) {
			out.Items = append(out.Items, &runtimeapi.PodSandbox{Id: s.id, Metadata: s.config.GetMetadata(), State: s.state, Labels: s.config.GetLabels(), CreatedAt: s.created.UnixNano()})
		}
	}
	return out, nil
}

func (f *fakeRuntime) CreateContainer(ctx context.Context, req *runtimeapi.CreateContainerRequest) (*runtimeapi.CreateContainerResponse, error) {
	f.enter("CreateContainer", req)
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
	f.containers[id] = &fakeContainer{id: id, sandbox: s.id, config: req.GetConfig(), state: runtimeapi.ContainerState_CONTAINER_CREATED, created: time.Now()}
	return &runtimeapi.CreateContainerResponse{ContainerId: id}, nil
}

func (f *fakeRuntime) StartContainer(ctx context.Context, req *runtimeapi.StartContainerRequest) (*runtimeapi.StartContainerResponse, error) {
	f.enter("StartContainer", req)
	f.mu.Lock()
	defer f.mu.Unlock()
	c, ok := f.containers[req.GetContainerId()]
	if ok == false {
		return nil, status.Error(codes.NotFound, "no such container")
	}
	c.state, c.startedAt = runtimeapi.ContainerState_CONTAINER_RUNNING, time.Now()
	return &runtimeapi.StartContainerResponse{}, nil
}

func (f *fakeRuntime) StopContainer(ctx context.Context, req *runtimeapi.StopContainerRequest) (*runtimeapi.StopContainerResponse, error) {
	f.enter("StopContainer", req)
	f.mu.Lock()
	defer f.mu.Unlock()
	c, ok := f.containers[req.GetContainerId()]
	if ok == false {
		return nil, status.Error(codes.NotFound, "no such container")
	}
	f.exitLocked(c, 143)
	return &runtimeapi.StopContainerResponse{}, nil
}

func (f *fakeRuntime) RemoveContainer(ctx context.Context, req *runtimeapi.RemoveContainerRequest) (*runtimeapi.RemoveContainerResponse, error) {
	f.enter("RemoveContainer", req)
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.containers, req.GetContainerId())
	return &runtimeapi.RemoveContainerResponse{}, nil
}

func (f *fakeRuntime) ListContainers(ctx context.Context, req *runtimeapi.ListContainersRequest) (*runtimeapi.ListContainersResponse, error) {
	f.enter("ListContainers", req)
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
	f.enter("ContainerStatus", req)
	f.mu.Lock()
	defer f.mu.Unlock()
	c, ok := f.containers[req.GetContainerId()]
	if ok == false {
		return nil, status.Error(codes.NotFound, "no such container")
	}
	st := &runtimeapi.ContainerStatus{
		Id: c.id, Metadata: c.config.GetMetadata(), State: c.state, ExitCode: c.exitCode,
		CreatedAt: c.created.UnixNano(), StartedAt: c.startedAt.UnixNano(),
	}
	if c.finished.IsZero() == false {
		st.FinishedAt = c.finished.UnixNano()
	}
	return &runtimeapi.ContainerStatusResponse{Status: st}, nil
}

func (f *fakeRuntime) ImageStatus(ctx context.Context, req *runtimeapi.ImageStatusRequest) (*runtimeapi.ImageStatusResponse, error) {
	f.enter("ImageStatus", req)
	f.mu.Lock()
	defer f.mu.Unlock()
	ref := req.GetImage().GetImage()
	if f.images[ref] == false {
		return &runtimeapi.ImageStatusResponse{}, nil
	}
	return &runtimeapi.ImageStatusResponse{Image: &runtimeapi.Image{Id: "sha256:" + ref, RepoTags: []string{ref}, Size: 1234}}, nil
}

func (f *fakeRuntime) PullImage(ctx context.Context, req *runtimeapi.PullImageRequest) (*runtimeapi.PullImageResponse, error) {
	f.enter("PullImage", req)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.images[req.GetImage().GetImage()] = true
	return &runtimeapi.PullImageResponse{ImageRef: "sha256:" + req.GetImage().GetImage()}, nil
}
