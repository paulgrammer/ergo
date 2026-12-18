package csi

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"ergo.services/ergo/gen"
	"github.com/container-storage-interface/spec/lib/go/csi"
)

// cluster is a controller node with a controller plugin, and two workers
// with a node plugin each; the plugin is "fake" everywhere. Change the
// drivers and options, then start it.
type cluster struct {
	ctl, w1, w2          *testNode
	ctlDrv, w1Drv, w2Drv *fakeDriver
	ctlOpt, w1Opt, w2Opt Options
	ports                map[gen.Atom]uint16
}

const (
	ctlName gen.Atom = "ctl@localhost"
	w1Name  gen.Atom = "w1@localhost"
	w2Name  gen.Atom = "w2@localhost"
)

func newCluster(t *testing.T) *cluster {
	t.Helper()
	c := &cluster{
		ctlDrv: newFakeDriver(t, true, false),
		w1Drv:  newFakeDriver(t, false, true),
		w2Drv:  newFakeDriver(t, false, true),
	}
	c.ctlOpt = testOptions(t, c.ctlDrv.plugin("fake"))
	c.w1Opt = testOptions(t, c.w1Drv.plugin("fake"))
	c.w1Opt.Controller = ctlName
	c.w2Opt = testOptions(t, c.w2Drv.plugin("fake"))
	c.w2Opt.Controller = ctlName
	c.ports = map[gen.Atom]uint16{ctlName: freePort(t), w1Name: freePort(t), w2Name: freePort(t)}
	return c
}

func (c *cluster) start(t *testing.T) *cluster {
	t.Helper()
	c.ctl = c.startNode(t, ctlName, c.ctlOpt)
	c.w1 = c.startNode(t, w1Name, c.w1Opt)
	c.w2 = c.startNode(t, w2Name, c.w2Opt)
	c.ctl.waitPlugin(t, "fake")
	c.w1.waitPlugin(t, "fake")
	c.w2.waitPlugin(t, "fake")
	return c
}

// startNode starts a node of the cluster, with routes to the others.
func (c *cluster) startNode(t *testing.T, name gen.Atom, o Options) *testNode {
	t.Helper()
	n := startNodeOn(t, name, c.ports[name], o)
	for other, port := range c.ports {
		if other != name {
			route(t, n, other, port)
		}
	}
	return n
}

func TestCreate_Idempotent(t *testing.T) {
	c := newCluster(t)
	c.ctlOpt.Volumes = []Volume{{Name: "static", Plugin: "fake"}}
	c.start(t)

	// A volume from Options is created once the plugin answers.
	eventually(t, "the static volume", func() bool {
		for _, v := range c.ctl.volumes(t) {
			if v.Name == "static" && v.ID == "vol-static" {
				return true
			}
		}
		return false
	})

	// Two nodes create the same volume at once: one CreateVolume.
	v := Volume{Name: "data", Plugin: "fake", CapacityMin: 1 << 20}
	var wg sync.WaitGroup
	infos := make([]VolumeInfo, 2)
	errs := make([]error, 2)
	for i, n := range []*testNode{c.ctl, c.w1} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			infos[i], errs[i] = n.create(t, v)
		}()
	}
	wg.Wait()
	for i := range errs {
		if errs[i] != nil || infos[i].ID != "vol-data" || infos[i].Capacity != 1<<20 {
			t.Fatalf("create %d: %+v %v", i, infos[i], errs[i])
		}
	}
	if n := c.ctlDrv.count("CreateVolume"); n != 2 { // static and data
		t.Errorf("CreateVolume called %d times", n)
	}
	req := last[*csi.CreateVolumeRequest](t, c.ctlDrv, "CreateVolume")
	if req.GetName() != "data" || req.GetVolumeCapabilities()[0].GetAccessMode().GetMode() != csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER {
		t.Errorf("CreateVolume request: %v", req)
	}
	if got := infos[0].Context["made-by"]; got != "fake" {
		t.Errorf("volume context: %v", infos[0].Context)
	}

	// A volume of the same name with another plugin is not the same one.
	_, err := c.ctl.create(t, Volume{Name: "data", Plugin: "other"})
	wantError(t, err, "different volume")

	// A failed create can be asked again; the plugin gets the same name.
	c.ctlDrv.setFail("CreateVolume", errFake)
	_, err = c.ctl.create(t, Volume{Name: "retry", Plugin: "fake"})
	wantError(t, err, "fake failure")
	c.ctlDrv.setFail("CreateVolume", nil)
	if info := c.ctl.mustCreate(t, Volume{Name: "retry", Plugin: "fake"}); info.ID != "vol-retry" {
		t.Errorf("retried: %+v", info)
	}

	// Registering an existing volume makes no plugin call.
	calls := c.ctlDrv.count("CreateVolume")
	err, _ = c.w1.run(t, func(p gen.Process) any {
		_, err := Register(p, Volume{Name: "old", Plugin: "fake", ExternalID: "ext-1"})
		return err
	}).(error)
	if err != nil || c.ctl.volume(t, "old").Registered == false || c.ctlDrv.count("CreateVolume") != calls {
		t.Errorf("register: %v", err)
	}
}

func TestMount_StagesAndPublishes(t *testing.T) {
	c := newCluster(t).start(t)
	c.ctl.mustCreate(t, Volume{Name: "data", Plugin: "fake"})
	target := filepath.Join(tempDir(t), "mnt", "data")

	info := c.w1.mustMount(t, "data", target, false)
	if info.State != MountReady || info.ID != "vol-data" || info.Plugin != "fake" {
		t.Fatalf("mount: %+v", info)
	}
	if ev := nextOf[VolumeMounted](t, c.w1.events); ev.Info.Target != target {
		t.Errorf("event: %+v", ev)
	}

	pub := last[*csi.ControllerPublishVolumeRequest](t, c.ctlDrv, "ControllerPublishVolume")
	if pub.GetVolumeId() != "vol-data" || pub.GetNodeId() != c.w1Drv.nodeID {
		t.Errorf("ControllerPublishVolume: %v", pub)
	}
	staging := filepath.Join(c.w1Opt.StateDir, "staging", "fake", "data")
	stage := last[*csi.NodeStageVolumeRequest](t, c.w1Drv, "NodeStageVolume")
	if stage.GetStagingTargetPath() != staging || stage.GetPublishContext()["device"] != "/dev/fake/vol-data" ||
		stage.GetPublishContext()["node"] != c.w1Drv.nodeID || stage.GetVolumeContext()["made-by"] != "fake" {
		t.Errorf("NodeStageVolume: %v", stage)
	}
	publish := last[*csi.NodePublishVolumeRequest](t, c.w1Drv, "NodePublishVolume")
	if publish.GetTargetPath() != target || publish.GetStagingTargetPath() != staging ||
		publish.GetPublishContext()["device"] != "/dev/fake/vol-data" || publish.GetReadonly() {
		t.Errorf("NodePublishVolume: %v", publish)
	}

	claims := c.ctl.volume(t, "data").Claims
	if len(claims) != 1 || claims[0].Node != w1Name || claims[0].Target != target || claims[0].NodeID != c.w1Drv.nodeID {
		t.Errorf("claims: %+v", claims)
	}

	// Mounting it again at the same target changes nothing.
	c.w1.mustMount(t, "data", target, false)
	if c.w1Drv.count("NodePublishVolume") != 1 || c.ctlDrv.count("ControllerPublishVolume") != 1 {
		t.Error("mounting again made plugin calls")
	}
	mounts, _ := c.w1.run(t, func(p gen.Process) any { l, _ := ListMounts(p); return l }).([]MountInfo)
	if len(mounts) != 1 || mounts[0].Staging != staging {
		t.Errorf("mounts: %+v", mounts)
	}

	// A plugin that doesn't stage, or publish on the controller.
	c.ctlDrv.set(func(f *fakeDriver) { f.publish = false })
	c.w2Drv.set(func(f *fakeDriver) { f.stage = false })
	c.ctl.mustCreate(t, Volume{Name: "plain", Plugin: "fake"})
	// Make the plugins identify again.
	c.ctlDrv.setFail("Probe", errFake)
	c.w2Drv.setFail("Probe", errFake)
	eventually(t, "plugins down", func() bool {
		ps, _ := c.w2.run(t, func(p gen.Process) any { l, _ := Plugins(p); return l }).([]PluginInfo)
		pc, _ := c.ctl.run(t, func(p gen.Process) any { l, _ := Plugins(p); return l }).([]PluginInfo)
		return ps[0].Healthy == false && pc[0].Healthy == false
	})
	c.ctlDrv.setFail("Probe", nil)
	c.w2Drv.setFail("Probe", nil)
	c.ctl.waitPlugin(t, "fake")
	if p := c.w2.waitPlugin(t, "fake"); p.hasNode(capStage) {
		t.Fatalf("still stages: %+v", p)
	}
	plain := filepath.Join(tempDir(t), "plain")
	if info := c.w2.mustMount(t, "plain", plain, false); info.Staging != "" {
		t.Errorf("staged: %+v", info)
	}
	if c.w2Drv.count("NodeStageVolume") != 0 || c.ctlDrv.count("ControllerPublishVolume") != 1 {
		t.Error("staged or published on the controller")
	}
	if p := last[*csi.NodePublishVolumeRequest](t, c.w2Drv, "NodePublishVolume"); p.GetStagingTargetPath() != "" {
		t.Errorf("publish with a staging path: %v", p)
	}
}

// A failed publish undoes the stage and the claim.
func TestMount_FailureUndoes(t *testing.T) {
	c := newCluster(t).start(t)
	c.ctl.mustCreate(t, Volume{Name: "data", Plugin: "fake"})
	c.w1Drv.setFail("NodePublishVolume", errFake)
	_, err := c.w1.mount(t, "data", filepath.Join(tempDir(t), "data"), false)
	wantError(t, err, "fake failure")
	if c.w1Drv.count("NodeUnstageVolume") != 1 || c.ctlDrv.count("ControllerUnpublishVolume") != 1 {
		t.Error("not undone")
	}
	if claims := c.ctl.volume(t, "data").Claims; len(claims) != 0 {
		t.Errorf("claims left: %+v", claims)
	}
	mounts, _ := c.w1.run(t, func(p gen.Process) any { l, _ := ListMounts(p); return l }).([]MountInfo)
	if len(mounts) != 0 {
		t.Errorf("mounts left: %+v", mounts)
	}
}

func TestAccessModes(t *testing.T) {
	c := newCluster(t).start(t)
	c.ctl.mustCreate(t, Volume{Name: "single", Plugin: "fake"})
	c.ctl.mustCreate(t, Volume{Name: "readers", Plugin: "fake", Capabilities: []Capability{{AccessMode: MultiNodeReaderOnly}}})
	c.ctl.mustCreate(t, Volume{Name: "onewriter", Plugin: "fake", Capabilities: []Capability{{AccessMode: MultiNodeSingleWriter}}})
	dir := tempDir(t)
	at := func(name string) string { return filepath.Join(dir, name) }

	// single-node-writer: one node only, with any number of targets.
	c.w1.mustMount(t, "single", at("w1-single"), false)
	c.w1.mustMount(t, "single", at("w1-single-2"), false)
	_, err := c.w2.mount(t, "single", at("w2-single"), false)
	wantError(t, err, "single-node-writer: mounted on 'w1@localhost'")
	_, err = c.w2.mount(t, "single", at("w2-single"), true)
	wantError(t, err, "single-node-writer")

	// multi-node-reader-only: anyone, read-only.
	c.w1.mustMount(t, "readers", at("w1-readers"), true)
	c.w2.mustMount(t, "readers", at("w2-readers"), true)
	_, err = c.w2.mount(t, "readers", at("w2-readers-rw"), false)
	wantError(t, err, "read-only")

	// multi-node-single-writer: one writer, any readers.
	c.w1.mustMount(t, "onewriter", at("w1-onewriter"), false)
	c.w2.mustMount(t, "onewriter", at("w2-onewriter"), true)
	_, err = c.w2.mount(t, "onewriter", at("w2-onewriter-rw"), false)
	wantError(t, err, "mounted read-write on 'w1@localhost'")

	// Once the writer is gone, another may write.
	if err := c.w1.unmount(t, "single", at("w1-single")); err != nil {
		t.Fatal(err)
	}
	if err := c.w1.unmount(t, "single", at("w1-single-2")); err != nil {
		t.Fatal(err)
	}
	c.w2.mustMount(t, "single", at("w2-single"), false)
}

func TestUnmount(t *testing.T) {
	c := newCluster(t).start(t)
	c.ctl.mustCreate(t, Volume{Name: "data", Plugin: "fake"})
	dir := tempDir(t)
	a, b := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	c.w1.mustMount(t, "data", a, false)
	c.w1.mustMount(t, "data", b, false)
	if c.ctlDrv.count("ControllerPublishVolume") != 1 || c.w1Drv.count("NodeStageVolume") != 1 || c.w1Drv.count("NodePublishVolume") != 2 {
		t.Fatal("two targets on one node: publish once, stage once, publish to each")
	}

	// Not the last target: only unpublished.
	if err := c.w1.unmount(t, "data", a); err != nil {
		t.Fatal(err)
	}
	if c.w1Drv.count("NodeUnpublishVolume") != 1 || c.w1Drv.count("NodeUnstageVolume") != 0 || c.ctlDrv.count("ControllerUnpublishVolume") != 0 {
		t.Error("first unmount went too far")
	}
	if claims := c.ctl.volume(t, "data").Claims; len(claims) != 1 || claims[0].Target != b {
		t.Errorf("claims: %+v", claims)
	}

	// The last: unstaged, and unpublished on the controller.
	if err := c.w1.unmount(t, "data", b); err != nil {
		t.Fatal(err)
	}
	if u := last[*csi.NodeUnpublishVolumeRequest](t, c.w1Drv, "NodeUnpublishVolume"); u.GetTargetPath() != b || u.GetVolumeId() != "vol-data" {
		t.Errorf("NodeUnpublishVolume: %v", u)
	}
	if u := last[*csi.NodeUnstageVolumeRequest](t, c.w1Drv, "NodeUnstageVolume"); u.GetStagingTargetPath() != filepath.Join(c.w1Opt.StateDir, "staging", "fake", "data") {
		t.Errorf("NodeUnstageVolume: %v", u)
	}
	if u := last[*csi.ControllerUnpublishVolumeRequest](t, c.ctlDrv, "ControllerUnpublishVolume"); u.GetNodeId() != c.w1Drv.nodeID {
		t.Errorf("ControllerUnpublishVolume: %v", u)
	}
	if claims := c.ctl.volume(t, "data").Claims; len(claims) != 0 {
		t.Errorf("claims: %+v", claims)
	}
	nextOf[VolumeUnmounted](t, c.w1.events)
	wantError(t, c.w1.unmount(t, "data", b), "not mounted")
}

func TestDelete_RefusedWhileClaimed(t *testing.T) {
	c := newCluster(t).start(t)
	c.ctl.mustCreate(t, Volume{Name: "data", Plugin: "fake"})
	target := filepath.Join(tempDir(t), "data")
	c.w1.mustMount(t, "data", target, false)

	del := func() error {
		err, _ := c.ctl.run(t, func(p gen.Process) any { return Delete(p, "data") }).(error)
		return err
	}
	wantError(t, del(), "mounted at 1 targets")
	err, _ := c.ctl.run(t, func(p gen.Process) any { return Deregister(p, "data") }).(error)
	wantError(t, err, "mounted at 1 targets")
	if c.ctlDrv.count("DeleteVolume") != 0 {
		t.Fatal("deleted while mounted")
	}

	if err := c.w1.unmount(t, "data", target); err != nil {
		t.Fatal(err)
	}
	if err := del(); err != nil {
		t.Fatal(err)
	}
	if d := last[*csi.DeleteVolumeRequest](t, c.ctlDrv, "DeleteVolume"); d.GetVolumeId() != "vol-data" {
		t.Errorf("DeleteVolume: %v", d)
	}
	if vs := c.ctl.volumes(t); len(vs) != 0 {
		t.Errorf("volumes left: %+v", vs)
	}
	wantError(t, del(), "no volume")
}

func TestTopology(t *testing.T) {
	c := newCluster(t)
	c.w1Drv.topology = map[string]string{"zone": "a", "rack": "1"}
	c.w2Drv.topology = map[string]string{"zone": "b"}
	c.start(t)
	info := c.ctl.mustCreate(t, Volume{Name: "zoned", Plugin: "fake", Topology: []map[string]string{{"zone": "a"}}})
	if len(info.Topology) != 1 || info.Topology[0]["zone"] != "a" {
		t.Fatalf("topology: %+v", info.Topology)
	}
	req := last[*csi.CreateVolumeRequest](t, c.ctlDrv, "CreateVolume")
	if r := req.GetAccessibilityRequirements().GetRequisite(); len(r) != 1 || r[0].GetSegments()["zone"] != "a" {
		t.Errorf("requisite topology: %v", req.GetAccessibilityRequirements())
	}
	dir := tempDir(t)
	c.w1.mustMount(t, "zoned", filepath.Join(dir, "w1"), false)
	if err := c.w1.unmount(t, "zoned", filepath.Join(dir, "w1")); err != nil {
		t.Fatal(err)
	}
	_, err := c.w2.mount(t, "zoned", filepath.Join(dir, "w2"), false)
	wantError(t, err, "not reachable from 'w2@localhost'")
}

func TestRegistry_SurvivesRestart(t *testing.T) {
	c := newCluster(t)
	c.ctlOpt.Store = nil // a FileStore in StateDir
	c.start(t)
	c.ctl.mustCreate(t, Volume{Name: "data", Plugin: "fake", Secrets: map[string]string{"token": "s3cret"}})
	target := filepath.Join(tempDir(t), "data")
	c.w1.mustMount(t, "data", target, false)

	c.ctl.Stop()
	c.ctl = c.startNode(t, ctlName, c.ctlOpt)
	c.ctl.waitPlugin(t, "fake")

	v := c.ctl.volume(t, "data")
	if v.ID != "vol-data" || len(v.Claims) != 1 || v.Claims[0].Node != w1Name {
		t.Fatalf("after restart: %+v", v)
	}
	// The claim is given back to the new controller, with the secrets kept.
	if err := c.w1.unmount(t, "data", target); err != nil {
		t.Fatal(err)
	}
	u := last[*csi.ControllerUnpublishVolumeRequest](t, c.ctlDrv, "ControllerUnpublishVolume")
	if u.GetSecrets()["token"] != "s3cret" {
		t.Errorf("secrets lost: %v", u)
	}
	if claims := c.ctl.volume(t, "data").Claims; len(claims) != 0 {
		t.Errorf("claims: %+v", claims)
	}
	info, err := os.Stat(filepath.Join(c.ctlOpt.StateDir, "volumes.json"))
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Errorf("volumes.json: %v %v", info, err)
	}
}

func TestPlugin_UpAndDown(t *testing.T) {
	drv := newFakeDriver(t, true, true)
	n := startNode(t, "solo@localhost", testOptions(t, drv.plugin("fake")))
	if up := nextOf[PluginUp](t, n.events); up.Info.Driver != "fake.csi.test" || up.Info.Controller == false || up.Info.Node == false {
		t.Fatalf("up: %+v", up)
	}
	info := n.waitPlugin(t, "fake")
	if info.NodeID != drv.nodeID || info.MaxVolumes != 10 || info.VendorVersion != "1.0.0" ||
		info.hasController(capCreateDelete) == false || info.hasNode(capStage) == false {
		t.Errorf("info: %+v", info)
	}

	drv.setFail("Probe", errFake)
	if down := nextOf[PluginDown](t, n.events); down.Info.Healthy || strings.Contains(down.Info.Error, "fake failure") == false {
		t.Fatalf("down: %+v", down)
	}
	_, err := n.create(t, Volume{Name: "data", Plugin: "fake"})
	wantError(t, err, "is down")

	drv.setFail("Probe", nil)
	nextOf[PluginUp](t, n.events)

	// The plugin goes away altogether.
	drv.stop()
	nextOf[PluginDown](t, n.events)
}

func TestAccess_AndManageFrom(t *testing.T) {
	c := newCluster(t)
	c.ctlOpt.ManageFrom = []string{"^w1@"}
	c.w1Opt.ManageFrom = []string{} // none
	c.start(t)
	dir := tempDir(t)

	// ManageFrom: w1 may create, w2 may not.
	_, err := c.w2.create(t, Volume{Name: "shared", Plugin: "fake"})
	wantError(t, err, "'w2@localhost' may not manage volumes")
	c.w1.mustCreate(t, Volume{
		Name: "shared", Plugin: "fake",
		Capabilities: []Capability{{AccessMode: MultiNodeMultiWriter}},
		Access:       &Access{Write: []string{"^w1@"}, Read: []string{"^w2@"}},
	})

	// Access: w1 writes, w2 only reads.
	c.w1.mustMount(t, "shared", filepath.Join(dir, "w1"), false)
	_, err = c.w2.mount(t, "shared", filepath.Join(dir, "w2"), false)
	wantError(t, err, "'w2@localhost' may not mount volume \"shared\" read-write")
	c.w2.mustMount(t, "shared", filepath.Join(dir, "w2"), true)

	// ManageFrom on a worker: nobody else may mount there; w2 lets anyone.
	err, _ = c.ctl.run(t, func(p gen.Process) any {
		_, err := MountOn(p, w1Name, "shared", filepath.Join(dir, "w1-remote"), true)
		return err
	}).(error)
	wantError(t, err, "'ctl@localhost' may not manage mounts on 'w1@localhost'")
	got := c.ctl.run(t, func(p gen.Process) any {
		info, err := MountOn(p, w2Name, "shared", filepath.Join(dir, "w2-remote"), true)
		if err != nil {
			return err
		}
		return info
	})
	if info, ok := got.(MountInfo); ok == false || info.State != MountReady {
		t.Fatalf("MountOn w2: %v", got)
	}
	mounts, _ := c.ctl.run(t, func(p gen.Process) any { l, _ := ListMountsOn(p, w2Name); return l }).([]MountInfo)
	if len(mounts) != 2 {
		t.Errorf("ListMountsOn: %+v", mounts)
	}
	err, _ = c.ctl.run(t, func(p gen.Process) any { return UnmountOn(p, w2Name, "shared", filepath.Join(dir, "w2-remote")) }).(error)
	if err != nil {
		t.Fatal(err)
	}
}

func TestNode_RestartReleasesGoneMounts(t *testing.T) {
	c := newCluster(t).start(t)
	c.ctl.mustCreate(t, Volume{Name: "gone", Plugin: "fake"})
	c.ctl.mustCreate(t, Volume{Name: "kept", Plugin: "fake"})
	dir := tempDir(t)
	gone, kept := filepath.Join(dir, "gone"), filepath.Join(dir, "kept")
	c.w1.mustMount(t, "gone", gone, false)
	c.w1.mustMount(t, "kept", kept, false)

	c.w1.Stop()
	if err := os.RemoveAll(gone); err != nil {
		t.Fatal(err)
	}
	c.w1 = c.startNode(t, w1Name, c.w1Opt) // the same Store

	eventually(t, "the gone mount's claim released", func() bool {
		return len(c.ctl.volume(t, "gone").Claims) == 0
	})
	if u := last[*csi.NodeUnpublishVolumeRequest](t, c.w1Drv, "NodeUnpublishVolume"); u.GetTargetPath() != gone {
		t.Errorf("NodeUnpublishVolume: %v", u)
	}
	if c.w1Drv.count("NodeUnstageVolume") != 1 {
		t.Error("gone not unstaged, or kept unstaged too")
	}
	if u := last[*csi.ControllerUnpublishVolumeRequest](t, c.ctlDrv, "ControllerUnpublishVolume"); u.GetVolumeId() != "vol-gone" || c.ctlDrv.count("ControllerUnpublishVolume") != 1 {
		t.Errorf("ControllerUnpublishVolume: %v", u)
	}
	if claims := c.ctl.volume(t, "kept").Claims; len(claims) != 1 {
		t.Errorf("kept claims: %+v", claims)
	}
	mounts, _ := c.w1.run(t, func(p gen.Process) any { l, _ := ListMounts(p); return l }).([]MountInfo)
	if len(mounts) != 1 || mounts[0].Target != kept || mounts[0].State != MountReady {
		t.Errorf("mounts: %+v", mounts)
	}
}

// A claim the controller can't take back is given back later.
func TestUnmount_ReleaseRetried(t *testing.T) {
	c := newCluster(t).start(t)
	c.ctl.mustCreate(t, Volume{Name: "data", Plugin: "fake"})
	target := filepath.Join(tempDir(t), "data")
	c.w1.mustMount(t, "data", target, false)

	c.ctlDrv.setFail("ControllerUnpublishVolume", errFake)
	if err := c.w1.unmount(t, "data", target); err != nil {
		t.Fatal(err)
	}
	mounts, _ := c.w1.run(t, func(p gen.Process) any { l, _ := ListMounts(p); return l }).([]MountInfo)
	if len(mounts) != 1 || mounts[0].State != MountReleasing {
		t.Fatalf("mounts: %+v", mounts)
	}
	time.Sleep(300 * time.Millisecond)
	c.ctlDrv.setFail("ControllerUnpublishVolume", nil)
	eventually(t, "the claim released", func() bool { return len(c.ctl.volume(t, "data").Claims) == 0 })
	eventually(t, "the mount forgotten", func() bool {
		mounts, _ := c.w1.run(t, func(p gen.Process) any { l, _ := ListMounts(p); return l }).([]MountInfo)
		return len(mounts) == 0
	})
	if c.w1Drv.count("NodeUnpublishVolume") != 1 {
		t.Error("unpublished more than once")
	}
}

func TestSnapshotsAndExpand(t *testing.T) {
	c := newCluster(t).start(t)
	c.ctl.mustCreate(t, Volume{Name: "data", Plugin: "fake", Secrets: map[string]string{"k": "v"}})
	c.ctl.mustCreate(t, Volume{Name: "other", Plugin: "fake"})

	got := c.w1.run(t, func(p gen.Process) any {
		s, err := CreateSnapshot(p, "data", "daily", nil)
		if err != nil {
			return err
		}
		if _, err := CreateSnapshot(p, "other", "weekly", nil); err != nil {
			return err
		}
		list, err := ListSnapshots(p, "fake", "data")
		if err != nil {
			return err
		}
		all, err := ListSnapshots(p, "fake", "")
		if err != nil {
			return err
		}
		if err := DeleteSnapshot(p, "fake", s.ID, nil); err != nil {
			return err
		}
		after, err := ListSnapshots(p, "fake", "")
		if err != nil {
			return err
		}
		return [][]SnapshotInfo{{s}, list, all, after}
	})
	r, ok := got.([][]SnapshotInfo)
	if ok == false {
		t.Fatalf("snapshots: %v", got)
	}
	if r[0][0].ID != "snap-daily" || r[0][0].SourceID != "vol-data" || r[0][0].Ready == false {
		t.Errorf("created: %+v", r[0])
	}
	if len(r[1]) != 1 || len(r[2]) != 2 || len(r[3]) != 1 {
		t.Errorf("lists: %+v", r[1:])
	}
	if s := last[*csi.CreateSnapshotRequest](t, c.ctlDrv, "CreateSnapshot"); s.GetName() != "weekly" {
		t.Errorf("CreateSnapshot: %v", s)
	}

	got = c.w1.run(t, func(p gen.Process) any {
		info, err := Expand(p, "data", 4<<30, 0)
		if err != nil {
			return err
		}
		return info
	})
	if info, ok := got.(VolumeInfo); ok == false || info.Capacity != 4<<30 {
		t.Fatalf("expand: %v", got)
	}
	if e := last[*csi.ControllerExpandVolumeRequest](t, c.ctlDrv, "ControllerExpandVolume"); e.GetSecrets()["k"] != "v" {
		t.Errorf("ControllerExpandVolume: %v", e)
	}
	if v := c.ctl.volume(t, "data"); v.Capacity != 4<<30 {
		t.Errorf("capacity not kept: %+v", v)
	}
}

func TestNotRunning(t *testing.T) {
	n := startNode(t, "bare@localhost", testOptions(t))
	err, _ := n.run(t, func(p gen.Process) any {
		_, err := MountOn(p, "nobody@localhost", "data", "/mnt/data", false)
		return err
	}).(error)
	if err == nil {
		t.Fatal("mounted on a node that isn't there")
	}
	// A node with Controller set to another node has no registry.
	o := testOptions(t)
	o.Controller = "elsewhere@localhost"
	n2 := startNode(t, "worker@localhost", o)
	if c, _ := n2.run(t, func(p gen.Process) any { return Controller(p) }).(gen.Atom); c != "elsewhere@localhost" {
		t.Errorf("Controller: %s", c)
	}
	_, err = n.create(t, Volume{Name: "data", Plugin: "fake"})
	wantError(t, err, "no plugin")
}
