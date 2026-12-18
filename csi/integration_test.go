//go:build integration && linux

package csi

// Creates, mounts, writes, unmounts and deletes a volume with the CSI
// hostpath driver (csi-driver-host-path), twice: the application starts the
// driver as the plugin's Command, then has the cri application run the
// driver's official image as the plugin's Image, with containerd. Needs
// Linux, the right to mount, the driver and containerd;
// test/docker-compose.yml provides them:
//
//	docker compose -f test/docker-compose.yml run --rm test

import (
	"bufio"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"ergo.services/ergo/gen"
	"github.com/paulgrammer/ergo/cri"
)

func isMountPoint(t *testing.T, path string) bool {
	f, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	s := bufio.NewScanner(f)
	for s.Scan() {
		if fields := strings.Fields(s.Text()); len(fields) > 4 && fields[4] == path {
			return true
		}
	}
	return false
}

func TestIntegration_HostPath(t *testing.T) {
	bin := os.Getenv("HOSTPATH_PLUGIN")
	if bin == "" {
		t.Skip("HOSTPATH_PLUGIN not set")
	}
	socket := "/run/csi/hostpath.sock"
	o := Options{
		Plugins: []Plugin{{
			Name:     "hostpath",
			Endpoint: socket,
			Command: []string{bin,
				"--drivername=hostpath.csi.k8s.io",
				"--endpoint=unix://" + socket,
				"--nodeid=itest",
				"--statedir=/csi-data-dir",
				"--enable-attach=true",
			},
		}},
		StateDir:      "/var/lib/ergo-csi-itest",
		ProbeInterval: time.Second,
		RetryInterval: time.Second,
		CallTimeout:   30 * time.Second,
	}
	n := startNode(t, "itest@localhost", o)
	info := n.waitPlugin(t, "hostpath")
	t.Logf("plugin: %s %s, controller %v, node %v", info.Driver, info.VendorVersion, info.ControllerCapabilities, info.NodeCapabilities)

	exercise(t, n, "hostpath", "/mnt/itest")
}

// exercise creates a volume of plugin, mounts it under dir, writes to it,
// unmounts it, mounts it again read-only elsewhere to read the data back,
// and deletes it.
func exercise(t *testing.T, n *testNode, plugin, dir string) {
	v := n.mustCreate(t, Volume{Name: "itest", Plugin: plugin, CapacityMin: 10 << 20})
	t.Logf("volume %s", v.ID)

	// Mount, write, unmount.
	target := filepath.Join(dir, "rw")
	n.mustMount(t, "itest", target, false)
	if isMountPoint(t, target) == false {
		t.Fatalf("%s is not a mount point", target)
	}
	want := "written through CSI, " + time.Now().String()
	if err := os.WriteFile(filepath.Join(target, "hello.txt"), []byte(want), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := n.unmount(t, "itest", target); err != nil {
		t.Fatal(err)
	}
	if isMountPoint(t, target) {
		t.Error("still mounted after Unmount")
	}

	// Mounted again, read-only elsewhere: the data is there.
	ro := filepath.Join(dir, "ro")
	n.mustMount(t, "itest", ro, true)
	if got, err := os.ReadFile(filepath.Join(ro, "hello.txt")); err != nil || string(got) != want {
		t.Fatalf("read back: %q %v", got, err)
	}
	if err := os.WriteFile(filepath.Join(ro, "nope.txt"), []byte("x"), 0o644); err == nil {
		t.Error("wrote to a read-only mount")
	}
	if err := n.unmount(t, "itest", ro); err != nil {
		t.Fatal(err)
	}

	// Deleted: gone from the registry.
	if err, _ := n.run(t, func(p gen.Process) any { return Delete(p, "itest") }).(error); err != nil {
		t.Fatal(err)
	}
	if vs := n.volumes(t); len(vs) != 0 {
		t.Errorf("volumes left: %+v", vs)
	}
}

func TestIntegration_Image(t *testing.T) {
	image := os.Getenv("HOSTPATH_IMAGE")
	if image == "" {
		t.Skip("HOSTPATH_IMAGE not set")
	}
	socket := "/run/csi/image/hostpath.sock"
	state := "/var/lib/csi-hostpath-image"
	o := Options{
		Plugins: []Plugin{{
			Name:     "hostpath-image",
			Endpoint: socket,
			Image:    image,
			Args: []string{
				"--drivername=hostpath.csi.k8s.io",
				"--endpoint=unix://" + socket,
				"--nodeid=itest-image",
				"--statedir=" + state,
				"--enable-attach=true",
			},
			// The targets, and the driver's volumes, kept on the host.
			Paths: []string{"/mnt/itest-image", state},
		}},
		StateDir:      "/var/lib/ergo-csi-itest-image",
		ProbeInterval: time.Second,
		RetryInterval: time.Second,
		CallTimeout:   30 * time.Second,
	}
	n := startNode(t, "itest-image@localhost", o, cri.CreateApp(cri.Options{RetryInterval: time.Second}))

	// The image is pulled first.
	var info PluginInfo
	deadline := time.Now().Add(3 * time.Minute)
	for info.Healthy == false {
		if time.Now().After(deadline) {
			t.Fatalf("plugin not up: %+v", info)
		}
		time.Sleep(time.Second)
		plugins, _ := n.run(t, func(p gen.Process) any { l, _ := Plugins(p); return l }).([]PluginInfo)
		if len(plugins) == 1 {
			info = plugins[0]
		}
	}
	pod, ok := n.run(t, func(p gen.Process) any { i, _ := cri.Get(p, "csi-plugin-hostpath-image"); return i }).(cri.PodInfo)
	if ok == false || pod.State != cri.StateRunning {
		t.Fatalf("pod: %+v", pod)
	}
	t.Logf("plugin: %s %s in pod %s (%s), controller %v, node %v", info.Driver, info.VendorVersion, pod.Name, pod.Containers[0].ID, info.ControllerCapabilities, info.NodeCapabilities)

	exercise(t, n, "hostpath-image", "/mnt/itest-image")

	// A target the container doesn't see.
	n.mustCreate(t, Volume{Name: "elsewhere", Plugin: "hostpath-image", CapacityMin: 10 << 20})
	_, merr := n.mount(t, "elsewhere", "/srv/elsewhere", false)
	wantError(t, merr, "plugin's Paths")
	if err, _ := n.run(t, func(p gen.Process) any { return Delete(p, "elsewhere") }).(error); err != nil {
		t.Fatal(err)
	}

	// The application stops: the pod goes.
	if err := n.ApplicationStop(Name); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the pod removed", func() bool {
		err, _ := n.run(t, func(p gen.Process) any { _, err := cri.Get(p, pod.Name); return err }).(error)
		return errors.Is(err, cri.ErrNotFound)
	})
}
