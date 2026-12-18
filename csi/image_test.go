package csi

import (
	"path/filepath"
	"slices"
	"testing"
	"time"

	"ergo.services/ergo/gen"
	"github.com/paulgrammer/ergo/cri"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

// criOptions are the cri application's options for the fake runtime.
func criOptions(t *testing.T, f *fakeRuntime) cri.Options {
	return cri.Options{
		Endpoint:      f.endpoint(),
		LogDir:        tempDir(t),
		StopTimeout:   time.Second,
		RetryInterval: 50 * time.Millisecond,
		MaxBackoff:    400 * time.Millisecond,
		CallTimeout:   5 * time.Second,
	}
}

func lastOf[T any](t *testing.T, calls []T, method string) T {
	t.Helper()
	if len(calls) == 0 {
		t.Fatalf("no %s call", method)
	}
	return calls[len(calls)-1]
}

// A plugin with an Image runs in a cri pod: privileged, on the host's
// network and processes, sharing the socket's directory, StateDir and Paths
// both ways and /dev from the host. The fake driver plays the plugin the
// container would start. A mount target outside StateDir and Paths is
// refused; a pod removed behind the plugin's back runs again; the pod is
// removed when the application stops.
func TestPlugin_Image(t *testing.T) {
	rt := newFakeRuntime(t)
	drv := newFakeDriver(t, true, true)
	paths := tempDir(t)
	p := drv.plugin("img")
	p.Image = "registry.test/csi/driver:1.0"
	p.Args = []string{"--endpoint=unix://" + drv.socket, "--v=5"}
	p.Env = []string{"DRIVER_MODE=all"}
	p.Paths = []string{paths}
	o := testOptions(t, p)
	n := startNode(t, "imaged@localhost", o, cri.CreateApp(criOptions(t, rt)))
	n.waitPlugin(t, "img")

	// The pod asked for.
	sandbox := lastOf(t, rt.called("RunPodSandbox"), "RunPodSandbox").(*runtimeapi.RunPodSandboxRequest).GetConfig()
	if name := sandbox.GetMetadata().GetName(); name != "csi-plugin-img" {
		t.Errorf("pod name %q", name)
	}
	ns := sandbox.GetLinux().GetSecurityContext().GetNamespaceOptions()
	if ns.GetNetwork() != runtimeapi.NamespaceMode_NODE || ns.GetPid() != runtimeapi.NamespaceMode_NODE {
		t.Errorf("namespaces: %v", ns)
	}
	if sandbox.GetLinux().GetSecurityContext().GetPrivileged() == false {
		t.Error("the sandbox isn't privileged")
	}
	c := lastOf(t, rt.called("CreateContainer"), "CreateContainer").(*runtimeapi.CreateContainerRequest).GetConfig()
	if c.GetImage().GetImage() != p.Image || slices.Equal(c.GetArgs(), p.Args) == false || len(c.GetCommand()) != 0 {
		t.Errorf("image %q, command %q, args %q", c.GetImage().GetImage(), c.GetCommand(), c.GetArgs())
	}
	if envs := c.GetEnvs(); len(envs) != 1 || envs[0].GetKey() != "DRIVER_MODE" || string(envs[0].GetValue()) != "all" {
		t.Errorf("env: %v", envs)
	}
	if c.GetLinux().GetSecurityContext().GetPrivileged() == false {
		t.Error("the container isn't privileged")
	}
	type mount struct {
		host, container string
		propagation     runtimeapi.MountPropagation
	}
	var mounts []mount
	for _, m := range c.GetMounts() {
		if m.GetReadonly() {
			t.Errorf("read-only mount %v", m)
		}
		mounts = append(mounts, mount{m.GetHostPath(), m.GetContainerPath(), m.GetPropagation()})
	}
	both := runtimeapi.MountPropagation_PROPAGATION_BIDIRECTIONAL
	want := []mount{
		{filepath.Dir(drv.socket), filepath.Dir(drv.socket), both},
		{o.StateDir, o.StateDir, both},
		{paths, paths, both},
		{"/dev", "/dev", runtimeapi.MountPropagation_PROPAGATION_HOST_TO_CONTAINER},
	}
	if slices.Equal(mounts, want) == false {
		t.Errorf("mounts:\n%v\nwant\n%v", mounts, want)
	}

	// Targets: refused outside StateDir and Paths, with the fix; fine under
	// Paths.
	n.mustCreate(t, Volume{Name: "data", Plugin: "img"})
	_, err := n.mount(t, "data", filepath.Join(tempDir(t), "data"), false)
	wantError(t, err, "add a directory holding it to the plugin's Paths")
	_, err = n.mount(t, "data", paths, false)
	wantError(t, err, "under none of them")
	if drv.count("NodePublishVolume") != 0 {
		t.Error("published at a refused target")
	}
	target := filepath.Join(paths, "data")
	n.mustMount(t, "data", target, false)
	if err := n.unmount(t, "data", target); err != nil {
		t.Fatal(err)
	}

	// Removed by someone else: run again.
	if err, _ := n.run(t, func(p gen.Process) any { return cri.Remove(p, "csi-plugin-img") }).(error); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the pod run again", func() bool { return rt.count("RunPodSandbox") == 2 && rt.sandboxCount() == 1 })

	// The application stops: the pod is removed.
	if err := n.ApplicationStop(Name); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the pod removed", func() bool { return rt.sandboxCount() == 0 })
}

// The cri application is a dependency only with a plugin that has an Image.
func TestImage_DependsOnCRI(t *testing.T) {
	for _, image := range []string{"", "registry.test/csi/driver:1.0"} {
		o := applyDefaults(Options{Plugins: []Plugin{{Name: "p", Endpoint: "/run/csi/p.sock", Image: image}}})
		spec, err := CreateApp(o).Load()
		if err != nil {
			t.Fatal(err)
		}
		if got := slices.Contains(spec.Depends.Applications, cri.Name); got != (image != "") {
			t.Errorf("image %q: depends on cri %v", image, got)
		}
	}
}

func TestWithin(t *testing.T) {
	for _, c := range []struct {
		path, dir string
		want      bool
	}{
		{"/mnt/a", "/mnt", true},
		{"/mnt/a/b", "/mnt/", true},
		{"/mnt", "/mnt", false},
		{"/mntx/a", "/mnt", false},
		{"/var/lib/x", "/mnt", false},
		{"/mnt/../etc", "/mnt", false},
		{"/mnt/..a", "/mnt", true},
	} {
		if got := within(c.path, c.dir); got != c.want {
			t.Errorf("within(%q, %q) = %v", c.path, c.dir, got)
		}
	}
}
