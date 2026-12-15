package rclone

import (
	"strings"
	"testing"
	"time"

	"ergo.services/ergo/gen"
	"github.com/rclone/rclone/fs/config"
)

func TestApp_Lifecycle(t *testing.T) {
	f := newFake()
	o := Options{
		Remotes:       map[string]Remote{"app-media": {Type: "memory"}},
		Drives:        []Drive{{Name: "media", Remote: "app-media:videos", Path: "/mnt/media"}},
		RetryInterval: 100 * time.Millisecond,
	}
	f.install(&o)
	node, _ := startNode(t, "lifecycle@localhost", o)
	pid, events := spawnProbe(t, node)

	// The static drive mounts on its own.
	eventually(t, "static mount", func() bool { return f.isMounted("/mnt/media") })
	if config.LoadedData().HasSection("app-media") == false {
		t.Error("Options.Remotes not loaded")
	}
	list := run(t, node, pid, func(p gen.Process) any { l, _ := List(p); return l }).([]MountInfo)
	if len(list) != 1 || list[0].State != StateMounted || list[0].Static == false {
		t.Fatalf("list: %+v", list)
	}

	// An external unmount: down, then mounted again.
	f.exit("/mnt/media", errFake)
	if down := nextOf[MountDown](t, events); strings.Contains(down.Info.Error, "fake") == false {
		t.Fatalf("after exit: %#v", down)
	}
	if up := nextOf[MountUp](t, events); up.Info.Name != "media" {
		t.Fatalf("remount: %#v", up)
	}

	// A drive added at run time, with its own remote.
	got := run(t, node, pid, func(p gen.Process) any {
		info, err := Mount(p, Drive{
			Name: "scratch", Remote: "app-scratch:", Path: "/mnt/scratch",
			Remotes: map[string]Remote{"app-scratch": {Type: "memory"}},
			Options: map[string]string{"vfs_cache_mode": "writes"},
		})
		if err != nil {
			return err
		}
		return info
	})
	if info, ok := got.(MountInfo); ok == false || info.State != StateMounted || info.Static {
		t.Fatalf("Mount: %v", got)
	}
	nextOf[MountUp](t, events)
	if config.LoadedData().HasSection("app-scratch") == false {
		t.Error("the drive's remote not added")
	}

	// Refused: the same name, the same path, a remote that exists.
	for _, d := range []Drive{
		{Name: "scratch", Remote: "app-media:", Path: "/mnt/other"},
		{Name: "other", Remote: "app-media:", Path: "/mnt/scratch"},
		{Name: "other", Remote: "app-media:", Path: "/mnt/other", Remotes: map[string]Remote{"app-media": {Type: "memory"}}},
	} {
		if err, _ := run(t, node, pid, func(p gen.Process) any { _, err := Mount(p, d); return err }).(error); err == nil {
			t.Errorf("%+v accepted", d)
		}
	}

	// A failed run-time mount is reported and not kept, nor its remote.
	f.fail["broken"] = errFake
	err, _ := run(t, node, pid, func(p gen.Process) any {
		_, err := Mount(p, Drive{Name: "broken", Remote: "app-broken:", Path: "/mnt/broken",
			Remotes: map[string]Remote{"app-broken": {Type: "memory"}}})
		return err
	}).(error)
	if err == nil || config.LoadedData().HasSection("app-broken") {
		t.Errorf("failed mount: %v, remote left: %t", err, config.LoadedData().HasSection("app-broken"))
	}

	// Unmount removes the drive and its remote.
	if err, _ := run(t, node, pid, func(p gen.Process) any { return Unmount(p, "scratch") }).(error); err != nil {
		t.Fatal(err)
	}
	if f.isMounted("/mnt/scratch") || config.LoadedData().HasSection("app-scratch") {
		t.Error("unmounted drive or its remote left")
	}
	if err, _ := run(t, node, pid, func(p gen.Process) any { return Unmount(p, "scratch") }).(error); err == nil {
		t.Error("unmounting twice succeeded")
	}

	// Stopping the node unmounts everything and drops the remotes.
	node.Stop()
	if f.isMounted("/mnt/media") || config.LoadedData().HasSection("app-media") {
		t.Error("stop left the static drive or its remote")
	}
}

// A static drive that can't mount keeps being retried.
func TestApp_RetriesStaticMount(t *testing.T) {
	f := newFake()
	f.fail["late"] = errFake
	o := Options{Drives: []Drive{{Name: "late", Remote: ":memory:", Path: "/mnt/late"}}, RetryInterval: 50 * time.Millisecond}
	f.install(&o)
	node, _ := startNode(t, "retry@localhost", o)
	pid, _ := spawnProbe(t, node)

	time.Sleep(200 * time.Millisecond)
	list := run(t, node, pid, func(p gen.Process) any { l, _ := List(p); return l }).([]MountInfo)
	if len(list) != 1 || list[0].State != StateDown || strings.Contains(list[0].Error, "fake") == false {
		t.Fatalf("list while failing: %+v", list)
	}
	f.mu.Lock()
	delete(f.fail, "late")
	f.mu.Unlock()
	eventually(t, "mounted once the failure clears", func() bool { return f.isMounted("/mnt/late") })
}

// One node mounts a drive on another over the Ergo network.
func TestApp_MountOnAnotherNode(t *testing.T) {
	worker := newFake()
	wo := Options{}
	worker.install(&wo)
	workerNode, workerPort := startNode(t, "worker@localhost", wo)

	co := Options{}
	newFake().install(&co)
	controller, _ := startNode(t, "controller@localhost", co)
	route := gen.NetworkRoute{Route: gen.Route{Host: "localhost", Port: workerPort}}
	if err := controller.Network().AddRoute("^worker@localhost$", route, 10); err != nil {
		t.Fatal(err)
	}
	pid, _ := spawnProbe(t, controller)

	got := run(t, controller, pid, func(p gen.Process) any {
		info, err := MountOn(p, workerNode.Name(), Drive{
			Name: "remote", Remote: "net-media:bucket", Path: "/mnt/remote",
			Remotes: map[string]Remote{"net-media": {Type: "memory"}},
		})
		if err != nil {
			return err
		}
		return info
	})
	if info, ok := got.(MountInfo); ok == false || info.State != StateMounted {
		t.Fatalf("MountOn: %v", got)
	}
	if worker.isMounted("/mnt/remote") == false {
		t.Error("not mounted on the worker")
	}
	list := run(t, controller, pid, func(p gen.Process) any { l, _ := ListOn(p, workerNode.Name()); return l }).([]MountInfo)
	if len(list) != 1 || list[0].Name != "remote" {
		t.Errorf("ListOn: %+v", list)
	}
	// Errors come back across the wire too.
	if err, _ := run(t, controller, pid, func(p gen.Process) any { return UnmountOn(p, workerNode.Name(), "nope") }).(error); err == nil ||
		strings.Contains(err.Error(), "no mount named") == false {
		t.Errorf("remote error: %v", err)
	}
	if err, _ := run(t, controller, pid, func(p gen.Process) any { return UnmountOn(p, workerNode.Name(), "remote") }).(error); err != nil {
		t.Fatal(err)
	}
	if mounts, unmounts := worker.counts(); mounts != 1 || unmounts != 1 {
		t.Errorf("worker mounts %d, unmounts %d", mounts, unmounts)
	}
}
