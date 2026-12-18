package cri

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"ergo.services/ergo/gen"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

func TestRun_CreatesThePod(t *testing.T) {
	f := newFakeRuntime(t)
	f.set(func(f *fakeRuntime) { f.images["busybox"] = true })
	o := testOptions(t, f)
	n := startNode(t, "run@localhost", o)
	n.monitor(t)
	n.waitRuntime(t)

	user := int64(1000)
	pod := Pod{
		Name:   "web",
		Labels: map[string]string{"app": "web"},
		Ports:  []Port{{Container: 80, Host: 8080}},
		DNS:    &DNS{Servers: []string{"10.0.0.1"}},
		Containers: []Container{{
			Name:         "main",
			Image:        "busybox",
			Command:      []string{"sleep"},
			Env:          []string{"A=1", "B=x=y"},
			WorkingDir:   "/srv",
			Privileged:   true,
			Capabilities: []string{"NET_ADMIN"},
			User:         &user,
			CPU:          0.5,
			Memory:       64 << 20,
			Mounts: []Mount{
				{HostPath: "/data", ContainerPath: "/data", Propagation: PropagationBidirectional},
				{HostPath: "/etc/hosts", ContainerPath: "/etc/hosts", ReadOnly: true},
			},
			Devices: []Device{{HostPath: "/dev/fuse"}},
		}},
	}
	info := n.mustRun(t, pod)
	if info.State != StateRunning || info.SandboxID == "" || info.IP == "" || len(info.Containers) != 1 || info.Containers[0].ID == "" {
		t.Fatalf("run: %+v", info)
	}
	if info.Spec.RestartPolicy != RestartNever || info.Static {
		t.Errorf("a pod from Run: %+v", info)
	}
	if ev := nextOf[PodStarted](t, n.events, nil); ev.Info.Name != "web" {
		t.Errorf("event: %+v", ev)
	}

	sb := last[*runtimeapi.RunPodSandboxRequest](t, f, "RunPodSandbox").GetConfig()
	if sb.GetMetadata().GetName() != "web" || sb.GetMetadata().GetNamespace() != DefaultNamespace || sb.GetHostname() != "web" {
		t.Errorf("sandbox metadata: %v", sb)
	}
	wantLabels := map[string]string{LabelNode: "run@localhost", LabelPod: "web", LabelManaged: "true", "app": "web"}
	for k, v := range wantLabels {
		if sb.GetLabels()[k] != v {
			t.Errorf("sandbox label %s: %q", k, sb.GetLabels()[k])
		}
	}
	if sb.GetLinux().GetSecurityContext().GetPrivileged() == false {
		t.Error("a pod with a privileged container needs a privileged sandbox")
	}
	if pm := sb.GetPortMappings(); len(pm) != 1 || pm[0].GetHostPort() != 8080 || pm[0].GetContainerPort() != 80 || pm[0].GetProtocol() != runtimeapi.Protocol_TCP {
		t.Errorf("ports: %v", pm)
	}
	if sb.GetDnsConfig().GetServers()[0] != "10.0.0.1" || sb.GetLogDirectory() == "" || filepath.Dir(sb.GetLogDirectory()) != o.LogDir {
		t.Errorf("dns, logs: %v", sb)
	}

	cc := last[*runtimeapi.CreateContainerRequest](t, f, "CreateContainer").GetConfig()
	if cc.GetLabels()[LabelContainer] != "main" || cc.GetLabels()[LabelPod] != "web" || cc.GetLabels()[LabelNode] != "run@localhost" {
		t.Errorf("container labels: %v", cc.GetLabels())
	}
	sc := cc.GetLinux().GetSecurityContext()
	if sc.GetPrivileged() == false || sc.GetRunAsUser().GetValue() != 1000 || slices.Equal(sc.GetCapabilities().GetAddCapabilities(), []string{"NET_ADMIN"}) == false {
		t.Errorf("security: %v", sc)
	}
	if r := cc.GetLinux().GetResources(); r.GetCpuQuota() != 50000 || r.GetCpuPeriod() != 100000 || r.GetMemoryLimitInBytes() != 64<<20 {
		t.Errorf("resources: %v", r)
	}
	m := cc.GetMounts()
	if len(m) != 2 || m[0].GetPropagation() != runtimeapi.MountPropagation_PROPAGATION_BIDIRECTIONAL ||
		m[1].GetReadonly() == false || m[1].GetPropagation() != runtimeapi.MountPropagation_PROPAGATION_PRIVATE {
		t.Errorf("mounts: %v", m)
	}
	if d := cc.GetDevices(); len(d) != 1 || d[0].GetContainerPath() != "/dev/fuse" || d[0].GetPermissions() != "rwm" {
		t.Errorf("devices: %v", d)
	}
	if e := cc.GetEnvs(); len(e) != 2 || e[1].GetKey() != "B" || string(e[1].GetValue()) != "x=y" {
		t.Errorf("env: %v", e)
	}
	if cc.GetLogPath() != filepath.Join("main", "0.log") || cc.GetWorkingDir() != "/srv" || cc.GetCommand()[0] != "sleep" {
		t.Errorf("container: %v", cc)
	}

	// Running it again with the same spec returns it; another spec is
	// refused.
	if again := n.mustRun(t, pod); again.SandboxID != info.SandboxID || f.count("RunPodSandbox") != 1 {
		t.Errorf("run again: %+v", again)
	}
	other := pod
	other.Labels = map[string]string{"app": "other"}
	_, err := n.runPod(t, other)
	if errors.Is(err, ErrExists) == false {
		t.Errorf("another spec: %v", err)
	}
	if l := n.list(t); len(l) != 1 || l[0].Name != "web" {
		t.Errorf("list: %+v", l)
	}
	if _, err := n.get(t, "nope"); errors.Is(err, ErrNotFound) == false {
		t.Errorf("get unknown: %v", err)
	}

	// Stop: stopped, kept; Remove: gone.
	if err, _ := n.run(t, func(p gen.Process) any { return Stop(p, "web") }).(error); err != nil {
		t.Fatal(err)
	}
	nextOf[PodExited](t, n.events, nil)
	nextOf[PodStopped](t, n.events, nil)
	if got := n.mustGet(t, "web"); got.State != StateStopped || got.Containers[0].State != StateExited {
		t.Errorf("stopped: %+v", got)
	}
	if sc := last[*runtimeapi.StopContainerRequest](t, f, "StopContainer"); sc.GetTimeout() != 1 {
		t.Errorf("stop timeout: %v", sc)
	}
	if f.count("StopPodSandbox") != 1 || f.count("RemovePodSandbox") != 0 {
		t.Error("Stop removed the sandbox")
	}
	if err, _ := n.run(t, func(p gen.Process) any { return Remove(p, "web") }).(error); err != nil {
		t.Fatal(err)
	}
	nextOf[PodRemoved](t, n.events, nil)
	if _, err := n.get(t, "web"); errors.Is(err, ErrNotFound) == false || f.sandboxCount() != 0 {
		t.Errorf("removed: %v, %d sandboxes", err, f.sandboxCount())
	}
	if _, err := os.Stat(sb.GetLogDirectory()); err == nil {
		t.Error("the log directory is left")
	}
	if err, _ := n.run(t, func(p gen.Process) any { return Remove(p, "web") }).(error); errors.Is(err, ErrNotFound) == false {
		t.Errorf("remove again: %v", err)
	}
}

func TestRun_Fails(t *testing.T) {
	f := newFakeRuntime(t)
	f.set(func(f *fakeRuntime) { f.images["busybox"] = true })
	n := startNode(t, "fails@localhost", testOptions(t, f))
	n.waitRuntime(t)

	_, err := n.runPod(t, Pod{Name: "bad name!", Containers: []Container{{Name: "c", Image: "busybox"}}})
	wantError(t, err, "invalid pod name")
	_, err = n.runPod(t, Pod{Name: "p", Containers: []Container{{Name: "c", Image: "busybox", Mounts: []Mount{{HostPath: "/a", ContainerPath: "/a", Propagation: PropagationBidirectional}}}}})
	wantError(t, err, "privileged")

	// A container that can't start: the sandbox goes, the pod is forgotten.
	f.setFail("StartContainer", errFake)
	_, err = n.runPod(t, Pod{Name: "p", Containers: []Container{{Name: "c", Image: "busybox"}}})
	wantError(t, err, "fake failure")
	if f.sandboxCount() != 0 || f.count("RemovePodSandbox") != 1 {
		t.Errorf("%d sandboxes left", f.sandboxCount())
	}
	if _, err := n.get(t, "p"); errors.Is(err, ErrNotFound) == false {
		t.Errorf("failed pod kept: %v", err)
	}
	f.setFail("StartContainer", nil)
	n.mustRun(t, Pod{Name: "p", Containers: []Container{{Name: "c", Image: "busybox"}}})
}

func TestPull_Policies(t *testing.T) {
	f := newFakeRuntime(t)
	o := testOptions(t, f)
	o.Registries = map[string]Auth{
		"docker.io":           {Username: "hub", Password: "secret"},
		"registry.local:5000": {RegistryToken: "token"},
	}
	n := startNode(t, "pull@localhost", o)
	n.waitRuntime(t)

	// IfNotPresent: pulled when missing, with the registry's credentials.
	n.mustRun(t, Pod{Name: "a", Containers: []Container{{Name: "c", Image: "busybox"}}})
	pull := last[*runtimeapi.PullImageRequest](t, f, "PullImage")
	if pull.GetImage().GetImage() != "busybox" || pull.GetAuth().GetUsername() != "hub" || pull.GetAuth().GetPassword() != "secret" {
		t.Errorf("pull: %v", pull)
	}
	n.mustRun(t, Pod{Name: "b", Containers: []Container{{Name: "c", Image: "busybox"}}})
	if f.count("PullImage") != 1 {
		t.Errorf("IfNotPresent pulled a present image: %d pulls", f.count("PullImage"))
	}

	// Always: pulled every time.
	n.mustRun(t, Pod{Name: "c", Containers: []Container{{Name: "c", Image: "busybox", PullPolicy: PullAlways}}})
	if f.count("PullImage") != 2 {
		t.Errorf("Always: %d pulls", f.count("PullImage"))
	}

	// Never: the image must be there.
	_, err := n.runPod(t, Pod{Name: "d", Containers: []Container{{Name: "c", Image: "registry.local:5000/app:1", PullPolicy: PullNever}}})
	if errors.Is(err, ErrNotFound) == false {
		t.Errorf("Never: %v", err)
	}

	// Pull and Images.
	info, ok := n.run(t, func(p gen.Process) any {
		info, err := Pull(p, "registry.local:5000/app:1")
		if err != nil {
			return err
		}
		return info
	}).(ImageInfo)
	if ok == false || info.ID != "sha256:registry.local:5000/app:1" {
		t.Errorf("pull: %+v", info)
	}
	if a := last[*runtimeapi.PullImageRequest](t, f, "PullImage").GetAuth(); a.GetRegistryToken() != "token" || a.GetServerAddress() != "registry.local:5000" {
		t.Errorf("auth: %v", a)
	}
	images, _ := n.run(t, func(p gen.Process) any { l, _ := Images(p); return l }).([]ImageInfo)
	if len(images) != 2 {
		t.Errorf("images: %+v", images)
	}
}

func TestRegistryHost(t *testing.T) {
	for image, want := range map[string]string{
		"busybox":                     "docker.io",
		"library/nginx:1":             "docker.io",
		"docker.io/library/nginx":     "docker.io",
		"index.docker.io/x/y":         "docker.io",
		"ghcr.io/org/app:v1":          "ghcr.io",
		"localhost/app":               "localhost",
		"registry.local:5000/app:1":   "registry.local:5000",
		"registry.k8s.io/pause:3.10":  "registry.k8s.io",
		"quay.io/coreos/etcd@sha256:": "quay.io",
	} {
		if got := registryHost(image); got != want {
			t.Errorf("%s: %s, want %s", image, got, want)
		}
	}
}

func TestRestart_Always(t *testing.T) {
	f := newFakeRuntime(t)
	f.set(func(f *fakeRuntime) { f.images["busybox"] = true })
	n := startNode(t, "always@localhost", testOptions(t, f))
	n.monitor(t)
	n.waitRuntime(t)

	info := n.mustRun(t, Pod{Name: "svc", RestartPolicy: RestartAlways, Containers: []Container{{Name: "c", Image: "busybox"}}})
	first := info.Containers[0].ID

	// Each exit restarts it, in the same sandbox, after a backoff that
	// doubles.
	var backoffs []time.Duration
	id := first
	for i := range 3 {
		f.exit(id, int32(i))
		ex := nextOf[PodExited](t, n.events, nil)
		if ex.Name != "svc" || ex.Container != "c" || ex.Code != i {
			t.Fatalf("exited: %+v", ex)
		}
		r := nextOf[PodRestarting](t, n.events, nil)
		backoffs = append(backoffs, r.Backoff)
		started := nextOf[PodStarted](t, n.events, nil)
		if started.Info.Restarts != i+1 || started.Info.SandboxID != info.SandboxID {
			t.Fatalf("restarted: %+v", started.Info)
		}
		id = started.Info.Containers[0].ID
	}
	if backoffs[0] != 50*time.Millisecond || backoffs[1] != 100*time.Millisecond || backoffs[2] != 200*time.Millisecond {
		t.Errorf("backoffs: %v", backoffs)
	}
	cc := last[*runtimeapi.CreateContainerRequest](t, f, "CreateContainer").GetConfig()
	if cc.GetMetadata().GetAttempt() != 3 || cc.GetLogPath() != filepath.Join("c", "3.log") {
		t.Errorf("attempt: %v", cc.GetMetadata())
	}
	if f.count("RunPodSandbox") != 1 || f.count("RemoveContainer") != 3 {
		t.Errorf("sandboxes %d, removed containers %d", f.count("RunPodSandbox"), f.count("RemoveContainer"))
	}

	// The sandbox goes: the pod starts anew.
	f.set(func(f *fakeRuntime) {
		for _, s := range f.sandboxes {
			s.state = runtimeapi.PodSandboxState_SANDBOX_NOTREADY
		}
	})
	f.exit(id, 1)
	started := nextOf[PodStarted](t, n.events, nil)
	if started.Info.SandboxID == info.SandboxID || f.count("RunPodSandbox") != 2 || started.Info.State != StateRunning {
		t.Errorf("new sandbox: %+v", started.Info)
	}
	if f.hasSandbox(info.SandboxID) {
		t.Error("the old sandbox is left")
	}
}

func TestRestart_OnFailureAndNever(t *testing.T) {
	f := newFakeRuntime(t)
	f.set(func(f *fakeRuntime) { f.images["busybox"] = true })
	n := startNode(t, "onfailure@localhost", testOptions(t, f))
	n.monitor(t)
	n.waitRuntime(t)

	// OnFailure: a failure restarts it, a success doesn't.
	n.mustRun(t, Pod{Name: "job", RestartPolicy: RestartOnFailure, Containers: []Container{{Name: "c", Image: "busybox", Command: []string{"exit", "3"}}}})
	nextOf[PodRestarting](t, n.events, func(e PodRestarting) bool { return e.Name == "job" })
	nextOf[PodStarted](t, n.events, func(e PodStarted) bool { return e.Info.Name == "job" && e.Info.Restarts == 1 })

	n.mustRun(t, Pod{Name: "ok", RestartPolicy: RestartOnFailure, Containers: []Container{{Name: "c", Image: "busybox", Command: []string{"echo", "done"}}}})
	ex := nextOf[PodExited](t, n.events, func(e PodExited) bool { return e.Name == "ok" })
	if ex.Code != 0 || ex.Reason != "Completed" {
		t.Errorf("exited: %+v", ex)
	}
	info := n.waitState(t, "ok", StateExited)
	if info.Restarts != 0 || info.Containers[0].ExitCode != 0 {
		t.Errorf("ok: %+v", info)
	}

	// Never, the default for Run: left exited, with its exit code.
	n.mustRun(t, Pod{Name: "once", Containers: []Container{{Name: "c", Image: "busybox", Command: []string{"exit", "7"}}}})
	info = n.waitState(t, "once", StateExited)
	if info.Containers[0].ExitCode != 7 || info.Containers[0].Reason != "Error" || info.Restarts != 0 {
		t.Errorf("once: %+v", info)
	}
	// Running an exited pod again runs it anew.
	again := n.mustRun(t, Pod{Name: "once", Containers: []Container{{Name: "c", Image: "busybox", Command: []string{"exit", "7"}}}})
	if again.SandboxID == info.SandboxID {
		t.Errorf("ran again in the old sandbox: %+v", again)
	}
}

func TestStaticPods_AdoptedAfterRestart(t *testing.T) {
	f := newFakeRuntime(t)
	f.set(func(f *fakeRuntime) { f.images["busybox"] = true })
	o := testOptions(t, f)
	o.Pods = []Pod{
		{Name: "kept", Containers: []Container{{Name: "c", Image: "busybox"}}},
		{Name: "changed", Containers: []Container{{Name: "c", Image: "busybox"}}},
	}
	port := freePort(t)
	n := startNodeOn(t, "static@localhost", port, o)
	kept := n.waitState(t, "kept", StateRunning)
	changed := n.waitState(t, "changed", StateRunning)
	if kept.Static == false || kept.Spec.RestartPolicy != RestartAlways || kept.Adopted {
		t.Fatalf("static: %+v", kept)
	}
	// A pod from Run doesn't outlive the node.
	run := n.mustRun(t, Pod{Name: "temp", Containers: []Container{{Name: "c", Image: "busybox"}}})
	n.Stop()
	if f.hasSandbox(run.SandboxID) {
		t.Error("the pod from Run outlived the node")
	}
	if f.hasSandbox(kept.SandboxID) == false {
		t.Fatal("the static pod was removed with the node")
	}
	// A leftover of this node, and a sandbox of another node.
	leftover := f.addSandbox(map[string]string{LabelNode: "static@localhost", LabelPod: "old", LabelManaged: "true"}, "u1", "c")
	foreign := f.addSandbox(map[string]string{LabelNode: "other@localhost", LabelPod: "old", LabelManaged: "true"}, "u2", "c")

	o.Pods[1].Containers[0].Env = []string{"NEW=1"}
	runs := f.count("RunPodSandbox")
	n = startNodeOn(t, "static@localhost", port, o)
	n.monitor(t)
	got := n.waitState(t, "kept", StateRunning)
	if got.Adopted == false || got.SandboxID != kept.SandboxID || got.Containers[0].ID != kept.Containers[0].ID {
		t.Errorf("not adopted: %+v", got)
	}
	again := n.waitState(t, "changed", StateRunning)
	if again.Adopted || again.SandboxID == changed.SandboxID {
		t.Errorf("a changed pod was adopted: %+v", again)
	}
	eventually(t, "leftovers removed", func() bool {
		return f.hasSandbox(leftover) == false && f.hasSandbox(changed.SandboxID) == false
	})
	if f.hasSandbox(foreign) == false {
		t.Error("removed another node's sandbox")
	}
	if f.count("RunPodSandbox") != runs+1 {
		t.Errorf("%d sandboxes made, want 1", f.count("RunPodSandbox")-runs)
	}

	// The adopted pod is followed like the others.
	f.exit(got.Containers[0].ID, 2)
	ex := nextOf[PodExited](t, n.events, func(e PodExited) bool { return e.Name == "kept" })
	if ex.Code != 2 {
		t.Errorf("exited: %+v", ex)
	}
	nextOf[PodStarted](t, n.events, func(e PodStarted) bool { return e.Info.Name == "kept" && e.Info.Restarts == 1 })
}

func TestStaticPods_RetryUntilTheyStart(t *testing.T) {
	f := newFakeRuntime(t)
	o := testOptions(t, f)
	o.Pods = []Pod{{Name: "svc", Containers: []Container{{Name: "c", Image: "busybox"}}}}
	f.setFail("PullImage", errFake)
	n := startNode(t, "retry@localhost", o)
	n.monitor(t)
	r := nextOf[PodRestarting](t, n.events, nil)
	if r.Name != "svc" || r.Container != "" || r.Error == "" {
		t.Errorf("restarting: %+v", r)
	}
	if info := n.mustGet(t, "svc"); info.State != StateRestarting || info.Error == "" {
		t.Errorf("info: %+v", info)
	}
	f.setFail("PullImage", nil)
	info := n.waitState(t, "svc", StateRunning)
	if info.Error != "" {
		t.Errorf("error kept: %+v", info)
	}
}

func TestRuntime_UpAndDown(t *testing.T) {
	f := newFakeRuntime(t)
	f.set(func(f *fakeRuntime) { f.images["busybox"] = true })
	n := startNode(t, "updown@localhost", testOptions(t, f))
	n.monitor(t)
	info := n.waitRuntime(t)
	if info.Version != "1.0.0" || info.APIVersion != "v1" || len(info.Conditions) != 2 || info.Since.IsZero() {
		t.Errorf("runtime: %+v", info)
	}
	eventually(t, "events followed", func() bool { return n.waitRuntime(t).Events })

	f.set(func(f *fakeRuntime) { f.notReady = true })
	down := nextOf[RuntimeDown](t, n.events, nil)
	if down.Info.Up || down.Info.Error != "not ready: FakeNotReady (told not to be)" || down.Info.Name != "fake" {
		t.Errorf("down: %+v", down)
	}
	_, err := n.runPod(t, Pod{Name: "p", Containers: []Container{{Name: "c", Image: "busybox"}}})
	if errors.Is(err, ErrRuntimeDown) == false {
		t.Errorf("run while down: %v", err)
	}

	f.set(func(f *fakeRuntime) { f.notReady = false })
	if up := nextOf[RuntimeUp](t, n.events, nil); up.Info.Up == false {
		t.Errorf("up: %+v", up)
	}
	n.mustRun(t, Pod{Name: "p", Containers: []Container{{Name: "c", Image: "busybox"}}})

	f.setFail("Version", errFake)
	nextOf[RuntimeDown](t, n.events, nil)
	f.setFail("Version", nil)
	nextOf[RuntimeUp](t, n.events, nil)
	// The pods it had are still known.
	if got := n.mustGet(t, "p"); got.State != StateRunning {
		t.Errorf("after the runtime came back: %+v", got)
	}
}

// A runtime that is down when the node starts: requests fail until it is
// up.
func TestRuntime_DownAtStart(t *testing.T) {
	f := newFakeRuntime(t)
	f.set(func(f *fakeRuntime) {
		f.images["busybox"] = true
		f.notReady = true
	})
	n := startNode(t, "downatstart@localhost", testOptions(t, f))
	eventually(t, "runtime checked", func() bool {
		_, err := n.runPod(t, Pod{Name: "p", Containers: []Container{{Name: "c", Image: "busybox"}}})
		return errors.Is(err, ErrRuntimeDown)
	})
	f.set(func(f *fakeRuntime) { f.notReady = false })
	n.waitRuntime(t)
	n.mustRun(t, Pod{Name: "p", Containers: []Container{{Name: "c", Image: "busybox"}}})
}

func TestPolling_WithoutEvents(t *testing.T) {
	f := newFakeRuntime(t)
	f.set(func(f *fakeRuntime) {
		f.images["busybox"] = true
		f.noEvents = true
	})
	n := startNode(t, "poll@localhost", testOptions(t, f))
	n.monitor(t)
	n.waitRuntime(t)
	info := n.mustRun(t, Pod{Name: "p", RestartPolicy: RestartOnFailure, Containers: []Container{{Name: "c", Image: "busybox"}}})
	f.exit(info.Containers[0].ID, 1)
	nextOf[PodExited](t, n.events, nil)
	nextOf[PodStarted](t, n.events, func(e PodStarted) bool { return e.Info.Restarts == 1 })
	if rt := n.waitRuntime(t); rt.Events {
		t.Errorf("events: %+v", rt)
	}
}

func TestRemote_Access(t *testing.T) {
	f := newFakeRuntime(t)
	f.set(func(f *fakeRuntime) { f.images["busybox"] = true })
	o := testOptions(t, f)
	o.ManageFrom = []string{"^boss@"}
	o.Images = []string{"^busybox$"}
	const host, boss, peon gen.Atom = "host@localhost", "boss@localhost", "peon@localhost"
	ports := map[gen.Atom]uint16{host: freePort(t), boss: freePort(t), peon: freePort(t)}
	h := startNodeOn(t, host, ports[host], o)
	h.waitRuntime(t)
	other := testOptions(t, f)
	other.Namespace = "elsewhere"
	b := startNodeOn(t, boss, ports[boss], other)
	p := startNodeOn(t, peon, ports[peon], other)
	route(t, b, host, ports[host])
	route(t, p, host, ports[host])

	user := int64(7)
	pod := Pod{Name: "remote", Containers: []Container{{Name: "c", Image: "busybox", User: &user, Command: []string{"logs"}}}}
	info, _ := b.run(t, func(pr gen.Process) any {
		info, err := RunOn(pr, host, pod)
		if err != nil {
			return err
		}
		return info
	}).(PodInfo)
	if info.State != StateRunning || *info.Spec.Containers[0].User != 7 {
		t.Fatalf("run on: %+v", info)
	}
	if u := last[*runtimeapi.CreateContainerRequest](t, f, "CreateContainer").GetConfig().GetLinux().GetSecurityContext().GetRunAsUser(); u.GetValue() != 7 {
		t.Errorf("user over the wire: %v", u)
	}

	// Another image is refused, to another node.
	err, _ := b.run(t, func(pr gen.Process) any {
		_, err := RunOn(pr, host, Pod{Name: "x", Containers: []Container{{Name: "c", Image: "evil"}}})
		return err
	}).(error)
	if errors.Is(err, ErrImageRefused) == false {
		t.Errorf("image: %v", err)
	}
	err, _ = b.run(t, func(pr gen.Process) any { _, err := PullOn(pr, host, "evil"); return err }).(error)
	if errors.Is(err, ErrImageRefused) == false {
		t.Errorf("pull: %v", err)
	}

	// ExecSync and Logs on another node.
	res, _ := b.run(t, func(pr gen.Process) any {
		r, err := ExecSyncOn(pr, host, "remote", "", []string{"echo", "hi"}, time.Second)
		if err != nil {
			return err
		}
		return r
	}).(Result)
	if string(res.Stdout) != "hi\n" {
		t.Errorf("exec: %+v", res)
	}
	var lines []LogLine
	eventually(t, "logs", func() bool {
		lines, _ = b.run(t, func(pr gen.Process) any { l, _ := LogsOn(pr, host, "remote", "c", 0); return l }).([]LogLine)
		return len(lines) == 2
	})
	if lines[0].Text != "an error" || lines[1].Text != "a long line" {
		t.Errorf("logs: %+v", lines)
	}

	// A node ManageFrom doesn't list may look, not touch.
	l, _ := p.run(t, func(pr gen.Process) any { l, _ := ListOn(pr, host); return l }).([]PodInfo)
	if len(l) != 1 {
		t.Errorf("list: %+v", l)
	}
	for name, call := range map[string]func(pr gen.Process) error{
		"run":    func(pr gen.Process) error { _, err := RunOn(pr, host, pod); return err },
		"stop":   func(pr gen.Process) error { return StopOn(pr, host, "remote") },
		"remove": func(pr gen.Process) error { return RemoveOn(pr, host, "remote") },
		"exec": func(pr gen.Process) error {
			_, err := ExecSyncOn(pr, host, "remote", "", []string{"echo"}, 0)
			return err
		},
		"logs": func(pr gen.Process) error { _, err := LogsOn(pr, host, "remote", "", 0); return err },
		"pull": func(pr gen.Process) error { _, err := PullOn(pr, host, "busybox"); return err },
	} {
		err, _ := p.run(t, func(pr gen.Process) any { return call(pr) }).(error)
		if errors.Is(err, ErrNotAllowed) == false {
			t.Errorf("%s: %v", name, err)
		}
	}
	rt, _ := p.run(t, func(pr gen.Process) any { i, _ := RuntimeOn(pr, host); return i }).(RuntimeInfo)
	if rt.Up == false || rt.Name != "fake" {
		t.Errorf("runtime on: %+v", rt)
	}
	if err, _ := b.run(t, func(pr gen.Process) any { return RemoveOn(pr, host, "remote") }).(error); err != nil {
		t.Errorf("remove on: %v", err)
	}
}

// TestStopWithTimeout: a timeout of 0 kills at once; Stop keeps
// Options.StopTimeout; another node ManageFrom doesn't list is refused.
func TestStopWithTimeout(t *testing.T) {
	f := newFakeRuntime(t)
	f.set(func(f *fakeRuntime) { f.images["busybox"] = true })
	o := testOptions(t, f)
	o.StopTimeout = 3 * time.Second
	o.ManageFrom = []string{"^boss@"}
	const host, peon gen.Atom = "sthost@localhost", "peon@localhost"
	ports := map[gen.Atom]uint16{host: freePort(t), peon: freePort(t)}
	n := startNodeOn(t, host, ports[host], o)
	n.waitRuntime(t)
	n.monitor(t)
	pod := Pod{Name: "web", Containers: []Container{{Name: "c", Image: "busybox"}}}

	n.mustRun(t, pod)
	if err, _ := n.run(t, func(p gen.Process) any { return StopWithTimeout(p, "web", 0) }).(error); err != nil {
		t.Fatal(err)
	}
	nextOf[PodStopped](t, n.events, nil)
	if sc := last[*runtimeapi.StopContainerRequest](t, f, "StopContainer"); sc.GetTimeout() != 0 {
		t.Errorf("timeout 0: %v", sc)
	}
	n.mustRun(t, pod)
	if err, _ := n.run(t, func(p gen.Process) any { return StopWithTimeout(p, "web", 1500*time.Millisecond) }).(error); err != nil {
		t.Fatal(err)
	}
	nextOf[PodStopped](t, n.events, nil)
	if sc := last[*runtimeapi.StopContainerRequest](t, f, "StopContainer"); sc.GetTimeout() != 2 {
		t.Errorf("timeout 1.5s: %v", sc)
	}
	n.mustRun(t, pod)
	if err, _ := n.run(t, func(p gen.Process) any { return Stop(p, "web") }).(error); err != nil {
		t.Fatal(err)
	}
	nextOf[PodStopped](t, n.events, nil)
	if sc := last[*runtimeapi.StopContainerRequest](t, f, "StopContainer"); sc.GetTimeout() != 3 {
		t.Errorf("stop: %v", sc)
	}
	if err, _ := n.run(t, func(p gen.Process) any { return StopWithTimeout(p, "nope", 0) }).(error); errors.Is(err, ErrNotFound) == false {
		t.Errorf("stop unknown: %v", err)
	}

	p := startNodeOn(t, peon, ports[peon], testOptions(t, f))
	route(t, p, host, ports[host])
	err, _ := p.run(t, func(pr gen.Process) any { return StopWithTimeoutOn(pr, host, "web", 0) }).(error)
	if errors.Is(err, ErrNotAllowed) == false {
		t.Errorf("stop with timeout on: %v", err)
	}
}

// TestTerminate_AnswersOpenCalls: the calls cri_pods has not answered as it
// stops, in flight or queued, are answered with ErrNotRunning.
func TestTerminate_AnswersOpenCalls(t *testing.T) {
	f := newFakeRuntime(t)
	gate := make(chan struct{})
	defer close(gate)
	f.set(func(f *fakeRuntime) { f.pullGate = gate })
	n := startNode(t, "term@localhost", testOptions(t, f))
	n.waitRuntime(t)

	pod := Pod{Name: "slow", Containers: []Container{{Name: "c", Image: "busybox"}}}
	errs := make(chan error, 2)
	for range 2 {
		pid, err := n.Spawn(func() gen.ProcessBehavior { return &probe{} }, gen.ProcessOptions{}, make(chan any, 1))
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			v, err := n.CallWithTimeout(pid, probeRun(func(p gen.Process) any {
				_, err := Run(p, pod)
				return err
			}), 60)
			if err != nil {
				errs <- err
				return
			}
			err, _ = v.(probeResult).v.(error)
			errs <- err
		}()
	}
	eventually(t, "the pull", func() bool { return f.count("PullImage") >= 1 })
	time.Sleep(100 * time.Millisecond) // the second call is queued

	start := time.Now()
	go func() { _ = n.ApplicationStop("cri") }()
	for range 2 {
		select {
		case err := <-errs:
			if errors.Is(err, ErrNotRunning) == false {
				t.Errorf("open call: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("an open call wasn't answered")
		}
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("answered after %s", d)
	}
}
