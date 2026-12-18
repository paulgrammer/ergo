package csi

import (
	"context"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
	"ergo.services/ergo/net/registrar"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// fakeDriver is a CSI plugin serving Identity, Controller and Node over gRPC
// on a unix socket. It records the calls, and can be told to fail a method
// or to leave out a capability.
type fakeDriver struct {
	csi.UnimplementedIdentityServer
	csi.UnimplementedControllerServer
	csi.UnimplementedNodeServer

	socket string
	server *grpc.Server

	mu         sync.Mutex
	calls      []fakeCall
	fail       map[string]error // by method
	controller bool
	node       bool
	publish    bool
	stage      bool
	nodeID     string
	topology   map[string]string
	volumes    map[string]*csi.Volume // by name
	snapshots  map[string]*csi.Snapshot
}

type fakeCall struct {
	method string
	req    proto.Message
}

// newFakeDriver starts a driver on a socket in a short temporary directory:
// unix socket paths are limited to about 100 bytes, and t.TempDir() can be
// longer.
func newFakeDriver(t *testing.T, controller, node bool) *fakeDriver {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "csi")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	f := fakeDriverAt(filepath.Join(dir, "p.sock"), controller, node)
	f.serve(t)
	t.Cleanup(f.stop)
	return f
}

func fakeDriverAt(socket string, controller, node bool) *fakeDriver {
	return &fakeDriver{
		socket:     socket,
		fail:       map[string]error{},
		controller: controller,
		node:       node,
		publish:    true,
		stage:      true,
		nodeID:     "node-" + filepath.Base(filepath.Dir(socket)),
		volumes:    map[string]*csi.Volume{},
		snapshots:  map[string]*csi.Snapshot{},
	}
}

func (f *fakeDriver) serve(t testing.TB) {
	l, err := net.Listen("unix", f.socket)
	if err != nil {
		t.Fatal(err)
	}
	s := grpc.NewServer()
	csi.RegisterIdentityServer(s, f)
	csi.RegisterControllerServer(s, f)
	csi.RegisterNodeServer(s, f)
	f.mu.Lock()
	f.server = s
	f.mu.Unlock()
	go s.Serve(l) //nolint:errcheck // ends with stop
}

func (f *fakeDriver) stop() {
	f.mu.Lock()
	s := f.server
	f.mu.Unlock()
	s.Stop()
}

func (f *fakeDriver) plugin(name string) Plugin {
	return Plugin{Name: name, Endpoint: f.socket}
}

// enter records a call and returns the failure set for its method.
func (f *fakeDriver) enter(method string, req proto.Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, fakeCall{method: method, req: proto.Clone(req)})
	return f.fail[method]
}

func (f *fakeDriver) setFail(method string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		delete(f.fail, method)
		return
	}
	f.fail[method] = err
}

func (f *fakeDriver) set(change func(f *fakeDriver)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change(f)
}

// called returns the requests of a method, in order.
func (f *fakeDriver) called(method string) []proto.Message {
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

func (f *fakeDriver) count(method string) int { return len(f.called(method)) }

// last returns the last request of a method.
func last[T proto.Message](t *testing.T, f *fakeDriver, method string) T {
	t.Helper()
	calls := f.called(method)
	if len(calls) == 0 {
		t.Fatalf("no %s call", method)
	}
	return calls[len(calls)-1].(T)
}

// Identity

func (f *fakeDriver) GetPluginInfo(ctx context.Context, req *csi.GetPluginInfoRequest) (*csi.GetPluginInfoResponse, error) {
	if err := f.enter("GetPluginInfo", req); err != nil {
		return nil, err
	}
	return &csi.GetPluginInfoResponse{Name: "fake.csi.test", VendorVersion: "1.0.0"}, nil
}

func (f *fakeDriver) GetPluginCapabilities(ctx context.Context, req *csi.GetPluginCapabilitiesRequest) (*csi.GetPluginCapabilitiesResponse, error) {
	if err := f.enter("GetPluginCapabilities", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	out := &csi.GetPluginCapabilitiesResponse{}
	if f.controller {
		out.Capabilities = append(out.Capabilities, &csi.PluginCapability{Type: &csi.PluginCapability_Service_{
			Service: &csi.PluginCapability_Service{Type: csi.PluginCapability_Service_CONTROLLER_SERVICE},
		}})
	}
	return out, nil
}

func (f *fakeDriver) Probe(ctx context.Context, req *csi.ProbeRequest) (*csi.ProbeResponse, error) {
	if err := f.enter("Probe", req); err != nil {
		return nil, err
	}
	return &csi.ProbeResponse{Ready: wrapperspb.Bool(true)}, nil
}

// Controller

func (f *fakeDriver) ControllerGetCapabilities(ctx context.Context, req *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error) {
	if err := f.enter("ControllerGetCapabilities", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	types := []csi.ControllerServiceCapability_RPC_Type{
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT,
		csi.ControllerServiceCapability_RPC_LIST_SNAPSHOTS,
		csi.ControllerServiceCapability_RPC_EXPAND_VOLUME,
	}
	if f.publish {
		types = append(types, csi.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME)
	}
	out := &csi.ControllerGetCapabilitiesResponse{}
	for _, t := range types {
		out.Capabilities = append(out.Capabilities, &csi.ControllerServiceCapability{Type: &csi.ControllerServiceCapability_Rpc{
			Rpc: &csi.ControllerServiceCapability_RPC{Type: t},
		}})
	}
	return out, nil
}

func (f *fakeDriver) CreateVolume(ctx context.Context, req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
	if err := f.enter("CreateVolume", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if v, ok := f.volumes[req.GetName()]; ok {
		return &csi.CreateVolumeResponse{Volume: v}, nil
	}
	size := req.GetCapacityRange().GetRequiredBytes()
	if size == 0 {
		size = 1 << 30
	}
	v := &csi.Volume{
		VolumeId:      "vol-" + req.GetName(),
		CapacityBytes: size,
		VolumeContext: map[string]string{"made-by": "fake"},
	}
	if r := req.GetAccessibilityRequirements().GetRequisite(); len(r) > 0 {
		v.AccessibleTopology = []*csi.Topology{r[0]}
	}
	f.volumes[req.GetName()] = v
	return &csi.CreateVolumeResponse{Volume: v}, nil
}

func (f *fakeDriver) DeleteVolume(ctx context.Context, req *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error) {
	if err := f.enter("DeleteVolume", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for name, v := range f.volumes {
		if v.GetVolumeId() == req.GetVolumeId() {
			delete(f.volumes, name)
		}
	}
	return &csi.DeleteVolumeResponse{}, nil
}

func (f *fakeDriver) ControllerPublishVolume(ctx context.Context, req *csi.ControllerPublishVolumeRequest) (*csi.ControllerPublishVolumeResponse, error) {
	if err := f.enter("ControllerPublishVolume", req); err != nil {
		return nil, err
	}
	return &csi.ControllerPublishVolumeResponse{PublishContext: map[string]string{
		"device": "/dev/fake/" + req.GetVolumeId(),
		"node":   req.GetNodeId(),
	}}, nil
}

func (f *fakeDriver) ControllerUnpublishVolume(ctx context.Context, req *csi.ControllerUnpublishVolumeRequest) (*csi.ControllerUnpublishVolumeResponse, error) {
	if err := f.enter("ControllerUnpublishVolume", req); err != nil {
		return nil, err
	}
	return &csi.ControllerUnpublishVolumeResponse{}, nil
}

func (f *fakeDriver) ControllerExpandVolume(ctx context.Context, req *csi.ControllerExpandVolumeRequest) (*csi.ControllerExpandVolumeResponse, error) {
	if err := f.enter("ControllerExpandVolume", req); err != nil {
		return nil, err
	}
	return &csi.ControllerExpandVolumeResponse{CapacityBytes: req.GetCapacityRange().GetRequiredBytes()}, nil
}

func (f *fakeDriver) CreateSnapshot(ctx context.Context, req *csi.CreateSnapshotRequest) (*csi.CreateSnapshotResponse, error) {
	if err := f.enter("CreateSnapshot", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	s := &csi.Snapshot{SnapshotId: "snap-" + req.GetName(), SourceVolumeId: req.GetSourceVolumeId(), SizeBytes: 1 << 30, ReadyToUse: true}
	f.snapshots[s.SnapshotId] = s
	return &csi.CreateSnapshotResponse{Snapshot: s}, nil
}

func (f *fakeDriver) DeleteSnapshot(ctx context.Context, req *csi.DeleteSnapshotRequest) (*csi.DeleteSnapshotResponse, error) {
	if err := f.enter("DeleteSnapshot", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.snapshots, req.GetSnapshotId())
	return &csi.DeleteSnapshotResponse{}, nil
}

func (f *fakeDriver) ListSnapshots(ctx context.Context, req *csi.ListSnapshotsRequest) (*csi.ListSnapshotsResponse, error) {
	if err := f.enter("ListSnapshots", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	out := &csi.ListSnapshotsResponse{}
	for _, id := range slices.Sorted(maps.Keys(f.snapshots)) {
		s := f.snapshots[id]
		if req.GetSourceVolumeId() == "" || s.GetSourceVolumeId() == req.GetSourceVolumeId() {
			out.Entries = append(out.Entries, &csi.ListSnapshotsResponse_Entry{Snapshot: s})
		}
	}
	return out, nil
}

// Node

func (f *fakeDriver) NodeGetCapabilities(ctx context.Context, req *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	if err := f.enter("NodeGetCapabilities", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.node == false {
		return nil, status.Error(codes.Unimplemented, "no node service")
	}
	out := &csi.NodeGetCapabilitiesResponse{}
	if f.stage {
		out.Capabilities = append(out.Capabilities, &csi.NodeServiceCapability{Type: &csi.NodeServiceCapability_Rpc{
			Rpc: &csi.NodeServiceCapability_RPC{Type: csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME},
		}})
	}
	return out, nil
}

func (f *fakeDriver) NodeGetInfo(ctx context.Context, req *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
	if err := f.enter("NodeGetInfo", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	out := &csi.NodeGetInfoResponse{NodeId: f.nodeID, MaxVolumesPerNode: 10}
	if f.topology != nil {
		out.AccessibleTopology = &csi.Topology{Segments: maps.Clone(f.topology)}
	}
	return out, nil
}

func (f *fakeDriver) NodeStageVolume(ctx context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
	if err := f.enter("NodeStageVolume", req); err != nil {
		return nil, err
	}
	return &csi.NodeStageVolumeResponse{}, nil
}

func (f *fakeDriver) NodeUnstageVolume(ctx context.Context, req *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error) {
	if err := f.enter("NodeUnstageVolume", req); err != nil {
		return nil, err
	}
	return &csi.NodeUnstageVolumeResponse{}, nil
}

// NodePublishVolume makes the target, as a plugin mounting there would.
func (f *fakeDriver) NodePublishVolume(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	if err := f.enter("NodePublishVolume", req); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(req.GetTargetPath(), 0o755); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &csi.NodePublishVolumeResponse{}, nil
}

func (f *fakeDriver) NodeUnpublishVolume(ctx context.Context, req *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	if err := f.enter("NodeUnpublishVolume", req); err != nil {
		return nil, err
	}
	if err := os.RemoveAll(req.GetTargetPath()); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &csi.NodeUnpublishVolumeResponse{}, nil
}

var errFake = status.Error(codes.Internal, "fake failure")

// probe runs functions as a process and collects CSI events.
type probe struct {
	act.Actor
	events chan any
}

type probeRun func(gen.Process) any
type probeResult struct{ v any }

func (p *probe) Init(args ...any) error {
	p.events = args[0].(chan any)
	_, err := p.MonitorEvent(Event(p))
	return err
}

func (p *probe) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	return probeResult{request.(probeRun)(p)}, nil
}

func (p *probe) HandleEvent(message gen.MessageEvent) error {
	select {
	case p.events <- message.Message:
	default: // nobody reads them in this test
	}
	return nil
}

func freePort(t *testing.T) uint16 {
	t.Helper()
	l, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return uint16(l.Addr().(*net.TCPAddr).Port)
}

var (
	registrarOnce sync.Once
	registrarAt   uint16
)

// registrarPort is the port of this test process's own registrar. On the
// default port, the nodes would meet those of other test processes on the
// host, and their names would clash.
func registrarPort(t *testing.T) uint16 {
	registrarOnce.Do(func() { registrarAt = freePort(t) })
	return registrarAt
}

// testOptions returns options with short intervals, a state directory and a
// memory store.
func testOptions(t *testing.T, plugins ...Plugin) Options {
	t.Helper()
	return Options{
		Plugins:       plugins,
		StateDir:      tempDir(t),
		Store:         NewMemoryStore(),
		ProbeInterval: 100 * time.Millisecond,
		RetryInterval: 100 * time.Millisecond,
		CallTimeout:   5 * time.Second,
	}
}

func tempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "csi")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

type testNode struct {
	gen.Node
	port   uint16
	probe  gen.PID
	events chan any
}

// startNode starts a node with the application, and apps before it.
func startNode(t *testing.T, name gen.Atom, options Options, apps ...gen.ApplicationBehavior) *testNode {
	t.Helper()
	return startNodeOn(t, name, freePort(t), options, apps...)
}

func startNodeOn(t *testing.T, name gen.Atom, port uint16, options Options, apps ...gen.ApplicationBehavior) *testNode {
	t.Helper()
	nopt := gen.NodeOptions{Applications: append(apps, CreateApp(options))}
	nopt.Log.Level = gen.LogLevelError
	nopt.Log.DefaultLogger.DisableBanner = true
	nopt.Network.Cookie = "csi-test"
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "localhost", Port: port, PortRange: 1}}
	nopt.Network.Registrar = registrar.Create(registrar.Options{Port: registrarPort(t)})
	node, err := ergo.StartNode(name, nopt)
	if err != nil {
		t.Fatalf("start %s: %s", name, err)
	}
	t.Cleanup(node.Stop)
	n := &testNode{Node: node, port: port, events: make(chan any, 64)}
	pid, err := node.Spawn(func() gen.ProcessBehavior { return &probe{} }, gen.ProcessOptions{}, n.events)
	if err != nil {
		t.Fatalf("spawn probe: %s", err)
	}
	n.probe = pid
	return n
}

// route lets from reach to by name.
func route(t *testing.T, from *testNode, to gen.Atom, port uint16) {
	t.Helper()
	r := gen.NetworkRoute{Route: gen.Route{Host: "localhost", Port: port}}
	if err := from.Network().AddRoute("^"+string(to)+"$", r, 10); err != nil {
		t.Fatal(err)
	}
}

func (n *testNode) run(t *testing.T, f func(gen.Process) any) any {
	t.Helper()
	v, err := n.CallWithTimeout(n.probe, probeRun(f), 60)
	if err != nil {
		t.Fatalf("call probe: %s", err)
	}
	return v.(probeResult).v
}

// waitPlugin waits until the node's plugin is healthy.
func (n *testNode) waitPlugin(t *testing.T, name string) PluginInfo {
	t.Helper()
	var info PluginInfo
	eventually(t, "plugin "+name+" up on "+string(n.Name()), func() bool {
		plugins, _ := n.run(t, func(p gen.Process) any { l, _ := Plugins(p); return l }).([]PluginInfo)
		for _, p := range plugins {
			if p.Name == name && p.Healthy {
				info = p
				return true
			}
		}
		return false
	})
	return info
}

func (n *testNode) create(t *testing.T, v Volume) (VolumeInfo, error) {
	t.Helper()
	var info VolumeInfo
	err, _ := n.run(t, func(p gen.Process) any {
		var err error
		info, err = Create(p, v)
		return err
	}).(error)
	return info, err
}

func (n *testNode) mustCreate(t *testing.T, v Volume) VolumeInfo {
	t.Helper()
	info, err := n.create(t, v)
	if err != nil {
		t.Fatalf("create %s: %s", v.Name, err)
	}
	return info
}

func (n *testNode) mount(t *testing.T, volume, target string, readOnly bool) (MountInfo, error) {
	t.Helper()
	var info MountInfo
	err, _ := n.run(t, func(p gen.Process) any {
		var err error
		info, err = Mount(p, volume, target, readOnly)
		return err
	}).(error)
	return info, err
}

func (n *testNode) mustMount(t *testing.T, volume, target string, readOnly bool) MountInfo {
	t.Helper()
	info, err := n.mount(t, volume, target, readOnly)
	if err != nil {
		t.Fatalf("mount %s at %s on %s: %s", volume, target, n.Name(), err)
	}
	return info
}

func (n *testNode) unmount(t *testing.T, volume, target string) error {
	t.Helper()
	err, _ := n.run(t, func(p gen.Process) any { return Unmount(p, volume, target) }).(error)
	return err
}

func (n *testNode) volumes(t *testing.T) []VolumeInfo {
	t.Helper()
	l, _ := n.run(t, func(p gen.Process) any { l, _ := List(p); return l }).([]VolumeInfo)
	return l
}

func (n *testNode) volume(t *testing.T, name string) VolumeInfo {
	t.Helper()
	for _, v := range n.volumes(t) {
		if v.Name == name {
			return v
		}
	}
	t.Fatalf("no volume %s", name)
	return VolumeInfo{}
}

func next(t *testing.T, events chan any) any {
	t.Helper()
	select {
	case v := <-events:
		return v
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for an event")
	}
	return nil
}

// nextOf skips events until one of type T.
func nextOf[T any](t *testing.T, events chan any) T {
	t.Helper()
	for {
		if v, ok := next(t, events).(T); ok {
			return v
		}
	}
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for cond() == false {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func wantError(t *testing.T, err error, contains string) {
	t.Helper()
	if err == nil {
		t.Fatalf("no error, want one with %q", contains)
	}
	if contains != "" && strings.Contains(err.Error(), contains) == false {
		t.Fatalf("error %q, want one with %q", err, contains)
	}
}
