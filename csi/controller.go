package csi

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
)

func factoryController() gen.ProcessBehavior {
	return &controllerActor{}
}

// messageEnsure has the controller create the volumes of Options.Volumes it
// doesn't have yet.
type messageEnsure struct{}

// controllerActor keeps the volume registry and makes the controller plugin
// calls. Operations on one volume run one at a time, in the order they came.
type controllerActor struct {
	act.Actor
	jobs

	options  Options
	hub      *hub
	store    Store
	volumes  map[string]*VolumeRecord
	ensuring map[string]bool
	// ensureQueued is set while a messageEnsure is on its way.
	ensureQueued bool
}

func (a *controllerActor) Init(args ...any) error {
	a.options, a.hub, a.store = args[0].(Options), args[1].(*hub), args[2].(Store)
	a.jobs = newJobs()
	a.volumes = map[string]*VolumeRecord{}
	a.ensuring = map[string]bool{}
	records, err := a.store.LoadVolumes()
	if err != nil {
		return err
	}
	for _, r := range records {
		a.volumes[r.Info.Name] = &r
	}
	// Options may bring new secrets or access rules for volumes kept
	// already.
	for _, v := range a.options.Volumes {
		r, ok := a.volumes[v.Name]
		if ok == false || r.Info.Plugin != v.Plugin {
			continue
		}
		r.Secrets, r.Info.Access = v.Secrets, v.Access
		if err := a.store.SaveVolume(*r); err != nil {
			return err
		}
	}
	// Create the others once their plugin answers.
	if len(a.options.Volumes) > 0 {
		a.Send(a.PID(), messageEnsure{})
	}
	return nil
}

func (a *controllerActor) HandleMessage(from gen.PID, message any) error {
	switch m := message.(type) {
	case messageDone:
		a.done(m)
	case messageEnsure:
		a.ensureQueued = false
		for _, v := range a.options.Volumes {
			if _, ok := a.volumes[v.Name]; ok || a.ensuring[v.Name] {
				continue
			}
			if _, info, ok := a.hub.get(v.Plugin); ok && info.Healthy == false && info.Driver == "" && info.Error == errNotProbed {
				// The plugin starts with the application: wait for its
				// first probe rather than warn.
				a.ensureLater()
				continue
			}
			a.ensuring[v.Name] = true
			a.serial(v.Name, func() {
				a.create(v, func(_ VolumeInfo, err error) {
					delete(a.ensuring, v.Name)
					if err != nil {
						a.Log().Warning("csi: volume %s: %s (retrying in %s)", v.Name, err, a.options.RetryInterval)
						a.ensureLater()
					}
				})
			})
		}
	}
	return nil
}

// ensureLater tries the volumes of Options again after RetryInterval.
func (a *controllerActor) ensureLater() {
	if a.ensureQueued {
		return
	}
	a.ensureQueued = true
	a.SendAfter(a.PID(), messageEnsure{}, a.options.RetryInterval)
}

func (a *controllerActor) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	local := from.Node == a.Node().Name()
	switch request.(type) {
	case requestCreate, requestDeregister, requestDelete, requestExpand, requestCreateSnapshot, requestDeleteSnapshot:
		if local == false && allowed(a.options.ManageFrom, from.Node) == false {
			return reply{Error: fmt.Sprintf("csi: %s may not manage volumes on %s", from.Node, a.Node().Name())}, nil
		}
	}
	answer := func(r reply) {
		if err := a.SendResponse(from, ref, r); err != nil {
			a.Log().Debug("csi: answer %s: %s", from, err)
		}
	}

	switch r := request.(type) {
	case requestCreate:
		if err := validateVolume(r.Volume); err != nil {
			return reply{Error: err.Error()}, nil
		}
		a.serial(r.Volume.Name, func() {
			a.create(r.Volume, func(info VolumeInfo, err error) {
				answer(replyVolume(info, err))
			})
		})

	case requestDeregister:
		a.serial(r.Name, func() {
			defer a.release(r.Name)
			answer(replyVolume(VolumeInfo{}, a.deregister(r.Name)))
		})

	case requestDelete:
		a.serial(r.Name, func() { a.delete(r.Name, answer) })

	case requestExpand:
		a.serial(r.Name, func() { a.expand(r, answer) })

	case requestVolumes:
		var out []VolumeInfo
		for _, name := range slices.Sorted(maps.Keys(a.volumes)) {
			out = append(out, a.volumes[name].info())
		}
		return reply{Volumes: out}, nil

	case requestCreateSnapshot:
		a.createSnapshot(r, answer)

	case requestDeleteSnapshot:
		a.deleteSnapshot(r, answer)

	case requestSnapshots:
		a.listSnapshots(r, answer)

	case requestClaim:
		a.serial(r.Volume, func() { a.claim(from.Node, local, r, answer) })

	case requestRelease:
		a.serial(r.Volume, func() { a.unclaim(from.Node, r, answer) })

	default:
		return nil, nil
	}
	return nil, nil // answered once done
}

// controllerConn returns the connection to a plugin with the controller
// capability.
func (a *controllerActor) controllerConn(plugin, capability string) (*grpc.ClientConn, error) {
	conn, info, ok := a.hub.get(plugin)
	switch {
	case ok == false:
		return nil, fmt.Errorf("csi: no plugin %q on the controller node %s", plugin, a.Node().Name())
	case info.Healthy == false:
		return nil, fmt.Errorf("csi: plugin %q is down: %s", plugin, info.Error)
	case info.hasController(capability) == false:
		return nil, fmt.Errorf("csi: plugin %q can't %s", plugin, capability)
	}
	return conn, nil
}

// create creates or registers a volume, then calls done in the actor. It
// runs under serial(v.Name) and releases it.
func (a *controllerActor) create(v Volume, done func(VolumeInfo, error)) {
	finish := func(info VolumeInfo, err error) {
		done(info, err)
		a.release(v.Name)
	}
	v = v.withDefaults()
	if r, ok := a.volumes[v.Name]; ok {
		// Asking again is fine: it's the same volume.
		if r.Info.Plugin != v.Plugin || (v.ExternalID != "" && v.ExternalID != r.Info.ID) {
			finish(VolumeInfo{}, fmt.Errorf("csi: a different volume named %q exists", v.Name))
			return
		}
		finish(r.info(), nil)
		return
	}
	if v.ExternalID != "" {
		r := &VolumeRecord{Secrets: v.Secrets, Info: VolumeInfo{
			Name: v.Name, Plugin: v.Plugin, ID: v.ExternalID,
			Capacity: v.CapacityMin, Capabilities: v.Capabilities, Parameters: v.Parameters,
			Context: v.Context, Topology: v.Topology, Access: v.Access,
			Registered: true, Created: time.Now(),
		}}
		finish(r.info(), a.save(r))
		return
	}
	conn, err := a.controllerConn(v.Plugin, capCreateDelete)
	if err != nil {
		finish(VolumeInfo{}, err)
		return
	}
	req := &csi.CreateVolumeRequest{
		Name:               v.Name,
		VolumeCapabilities: specCapabilities(v.Capabilities),
		Parameters:         v.Parameters,
		Secrets:            v.Secrets,
	}
	if v.CapacityMin > 0 || v.CapacityMax > 0 {
		req.CapacityRange = &csi.CapacityRange{RequiredBytes: v.CapacityMin, LimitBytes: v.CapacityMax}
	}
	if v.FromSnapshot != "" {
		req.VolumeContentSource = &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Snapshot{
			Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: v.FromSnapshot},
		}}
	}
	if len(v.Topology) > 0 {
		req.AccessibilityRequirements = &csi.TopologyRequirement{
			Requisite: specTopology(v.Topology),
			Preferred: specTopology(v.Topology),
		}
	}
	timeout := a.options.CallTimeout
	a.start(a, func() any {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		resp, err := csi.NewControllerClient(conn).CreateVolume(ctx, req)
		if err != nil {
			return err
		}
		return resp.GetVolume()
	}, func(result any) {
		vol, ok := result.(*csi.Volume)
		if ok == false {
			finish(VolumeInfo{}, fmt.Errorf("csi: create volume %s: %w", v.Name, result.(error)))
			return
		}
		topology := fromTopology(vol.GetAccessibleTopology())
		if len(topology) == 0 {
			topology = v.Topology
		}
		r := &VolumeRecord{Secrets: v.Secrets, Info: VolumeInfo{
			Name: v.Name, Plugin: v.Plugin, ID: vol.GetVolumeId(),
			Capacity: vol.GetCapacityBytes(), Capabilities: v.Capabilities, Parameters: v.Parameters,
			Context: mergeMaps(vol.GetVolumeContext(), v.Context), Topology: topology, Access: v.Access,
			Created: time.Now(),
		}}
		if err := a.save(r); err != nil {
			finish(VolumeInfo{}, err)
			return
		}
		a.Log().Info("csi: created volume %s (%s) with %s", v.Name, r.Info.ID, v.Plugin)
		finish(r.info(), nil)
	})
}

func (a *controllerActor) deregister(name string) error {
	r, ok := a.volumes[name]
	if ok == false {
		return fmt.Errorf("csi: no volume named %q", name)
	}
	if len(r.Info.Claims) > 0 {
		return fmt.Errorf("csi: volume %q is mounted at %d targets", name, len(r.Info.Claims))
	}
	if err := a.store.DeleteVolume(name); err != nil {
		return err
	}
	delete(a.volumes, name)
	return nil
}

func (a *controllerActor) delete(name string, answer func(reply)) {
	finish := func(err error) {
		answer(replyVolume(VolumeInfo{}, err))
		a.release(name)
	}
	r, ok := a.volumes[name]
	if ok == false {
		finish(fmt.Errorf("csi: no volume named %q", name))
		return
	}
	if len(r.Info.Claims) > 0 {
		finish(fmt.Errorf("csi: volume %q is mounted at %d targets", name, len(r.Info.Claims)))
		return
	}
	conn, err := a.controllerConn(r.Info.Plugin, capCreateDelete)
	if err != nil {
		finish(err)
		return
	}
	req := &csi.DeleteVolumeRequest{VolumeId: r.Info.ID, Secrets: r.Secrets}
	timeout := a.options.CallTimeout
	a.start(a, func() any {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		_, err := csi.NewControllerClient(conn).DeleteVolume(ctx, req)
		if notFound(err) {
			return nil // gone already
		}
		return err
	}, func(result any) {
		if err, _ := result.(error); err != nil {
			finish(fmt.Errorf("csi: delete volume %s: %w", name, err))
			return
		}
		a.Log().Info("csi: deleted volume %s (%s)", name, r.Info.ID)
		finish(a.deregister(name))
	})
}

func (a *controllerActor) expand(e requestExpand, answer func(reply)) {
	finish := func(info VolumeInfo, err error) {
		answer(replyVolume(info, err))
		a.release(e.Name)
	}
	r, ok := a.volumes[e.Name]
	if ok == false {
		finish(VolumeInfo{}, fmt.Errorf("csi: no volume named %q", e.Name))
		return
	}
	conn, err := a.controllerConn(r.Info.Plugin, capExpand)
	if err != nil {
		finish(VolumeInfo{}, err)
		return
	}
	req := &csi.ControllerExpandVolumeRequest{
		VolumeId:         r.Info.ID,
		CapacityRange:    &csi.CapacityRange{RequiredBytes: e.CapacityMin, LimitBytes: e.CapacityMax},
		Secrets:          r.Secrets,
		VolumeCapability: specCapability(r.Info.Capabilities[0]),
	}
	timeout := a.options.CallTimeout
	a.start(a, func() any {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		resp, err := csi.NewControllerClient(conn).ControllerExpandVolume(ctx, req)
		if err != nil {
			return err
		}
		return resp
	}, func(result any) {
		resp, ok := result.(*csi.ControllerExpandVolumeResponse)
		if ok == false {
			finish(VolumeInfo{}, fmt.Errorf("csi: expand volume %s: %w", e.Name, result.(error)))
			return
		}
		r.Info.Capacity = resp.GetCapacityBytes()
		if err := a.save(r); err != nil {
			finish(VolumeInfo{}, err)
			return
		}
		finish(r.info(), nil)
	})
}

func (a *controllerActor) createSnapshot(s requestCreateSnapshot, answer func(reply)) {
	r, ok := a.volumes[s.Volume]
	if ok == false {
		answer(reply{Error: fmt.Sprintf("csi: no volume named %q", s.Volume)})
		return
	}
	conn, err := a.controllerConn(r.Info.Plugin, capSnapshot)
	if err != nil {
		answer(reply{Error: err.Error()})
		return
	}
	req := &csi.CreateSnapshotRequest{SourceVolumeId: r.Info.ID, Name: s.Name, Secrets: r.Secrets, Parameters: s.Parameters}
	plugin, timeout := r.Info.Plugin, a.options.CallTimeout
	a.start(a, func() any {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		resp, err := csi.NewControllerClient(conn).CreateSnapshot(ctx, req)
		if err != nil {
			return reply{Error: fmt.Sprintf("csi: snapshot %s: %s", s.Volume, err)}
		}
		return reply{Snapshots: []SnapshotInfo{fromSnapshot(plugin, resp.GetSnapshot())}}
	}, func(result any) { answer(result.(reply)) })
}

func (a *controllerActor) deleteSnapshot(s requestDeleteSnapshot, answer func(reply)) {
	conn, err := a.controllerConn(s.Plugin, capSnapshot)
	if err != nil {
		answer(reply{Error: err.Error()})
		return
	}
	req := &csi.DeleteSnapshotRequest{SnapshotId: s.ID, Secrets: s.Secrets}
	timeout := a.options.CallTimeout
	a.start(a, func() any {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		if _, err := csi.NewControllerClient(conn).DeleteSnapshot(ctx, req); err != nil && notFound(err) == false {
			return reply{Error: fmt.Sprintf("csi: delete snapshot %s: %s", s.ID, err)}
		}
		return reply{}
	}, func(result any) { answer(result.(reply)) })
}

func (a *controllerActor) listSnapshots(s requestSnapshots, answer func(reply)) {
	conn, err := a.controllerConn(s.Plugin, capListSnapshots)
	if err != nil {
		answer(reply{Error: err.Error()})
		return
	}
	source := ""
	if s.Volume != "" {
		r, ok := a.volumes[s.Volume]
		if ok == false {
			answer(reply{Error: fmt.Sprintf("csi: no volume named %q", s.Volume)})
			return
		}
		source = r.Info.ID
	}
	timeout := a.options.CallTimeout
	a.start(a, func() any {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		var out []SnapshotInfo
		token := ""
		for {
			resp, err := csi.NewControllerClient(conn).ListSnapshots(ctx, &csi.ListSnapshotsRequest{SourceVolumeId: source, StartingToken: token})
			if err != nil {
				return reply{Error: fmt.Sprintf("csi: list snapshots: %s", err)}
			}
			for _, e := range resp.GetEntries() {
				out = append(out, fromSnapshot(s.Plugin, e.GetSnapshot()))
			}
			if token = resp.GetNextToken(); token == "" {
				return reply{Snapshots: out}
			}
		}
	}, func(result any) { answer(result.(reply)) })
}

// claim gives node a volume for a target, if the volume's Access, access
// modes and topology allow it, after ControllerPublishVolume when the
// plugin needs it. It runs under serial(volume).
func (a *controllerActor) claim(node gen.Atom, local bool, c requestClaim, answer func(reply)) {
	finish := func(r reply) {
		answer(r)
		a.release(c.Volume)
	}
	refuse := func(format string, args ...any) { finish(reply{Error: fmt.Sprintf(format, args...)}) }

	r, ok := a.volumes[c.Volume]
	if ok == false {
		refuse("csi: no volume named %q", c.Volume)
		return
	}
	if local == false && mayClaim(r.Info.Access, node, c.ReadOnly) == false {
		refuse("csi: %s may not mount volume %q %s", node, c.Volume, rw(c.ReadOnly))
		return
	}
	i := slices.IndexFunc(c.Plugins, func(p nodePlugin) bool { return p.Plugin == r.Info.Plugin })
	if i < 0 {
		refuse("csi: %s has no node plugin %q up", node, r.Info.Plugin)
		return
	}
	np := c.Plugins[i]
	if reachable(r.Info.Topology, np.Topology) == false {
		refuse("csi: volume %q is not reachable from %s (volume topology %v, node topology %v)", c.Volume, node, r.Info.Topology, np.Topology)
		return
	}

	var others []Claim
	existing := -1
	for j, cl := range r.Info.Claims {
		if cl.Node == node && cl.Target == c.Target {
			existing = j
			continue
		}
		others = append(others, cl)
	}
	capability, err := pickCapability(r.Info.Capabilities, others, node, c.ReadOnly)
	if existing >= 0 {
		cl := r.Info.Claims[existing]
		if cl.ReadOnly != c.ReadOnly {
			refuse("csi: volume %q is mounted at %s on %s %s already", c.Volume, c.Target, node, rw(cl.ReadOnly))
			return
		}
		// The node asks again: it may not have heard the answer.
		finish(reply{Grant: grant{Volume: r.info(), Secrets: r.Secrets, Capability: capability, PublishContext: cl.PublishContext}})
		return
	}
	if err != nil {
		refuse("csi: volume %q: %s", c.Volume, err)
		return
	}
	add := func(publishContext map[string]string) {
		r.Info.Claims = append(slices.Clone(r.Info.Claims), Claim{
			Node: node, NodeID: np.NodeID, Target: c.Target, ReadOnly: c.ReadOnly,
			PublishContext: publishContext, Since: time.Now(),
		})
		if err := a.save(r); err != nil {
			refuse("%s", err)
			return
		}
		finish(reply{Grant: grant{Volume: r.info(), Secrets: r.Secrets, Capability: capability, PublishContext: publishContext}})
	}

	// Published to the node already, for another target.
	for _, cl := range others {
		if cl.Node == node {
			add(cl.PublishContext)
			return
		}
	}
	conn, info, ok := a.hub.get(r.Info.Plugin)
	if ok == false || info.Controller == false {
		add(nil) // a plugin with no controller service: nothing to publish
		return
	}
	if info.Healthy == false {
		refuse("csi: plugin %q is down: %s", r.Info.Plugin, info.Error)
		return
	}
	if info.hasController(capPublish) == false {
		add(nil)
		return
	}
	req := &csi.ControllerPublishVolumeRequest{
		VolumeId:         r.Info.ID,
		NodeId:           np.NodeID,
		VolumeCapability: specCapability(capability),
		Readonly:         c.ReadOnly && readerOnly(capability.AccessMode) && info.hasController(capPublishReadOnly),
		Secrets:          r.Secrets,
		VolumeContext:    r.Info.Context,
	}
	timeout := a.options.CallTimeout
	a.start(a, func() any {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		resp, err := csi.NewControllerClient(conn).ControllerPublishVolume(ctx, req)
		if err != nil {
			return err
		}
		return resp
	}, func(result any) {
		resp, ok := result.(*csi.ControllerPublishVolumeResponse)
		if ok == false {
			refuse("csi: publish volume %s to %s: %s", c.Volume, node, result.(error))
			return
		}
		add(resp.GetPublishContext())
	})
}

// unclaim takes back node's claim on a volume for a target, after
// ControllerUnpublishVolume if it was the node's last. It runs under
// serial(volume).
func (a *controllerActor) unclaim(node gen.Atom, u requestRelease, answer func(reply)) {
	finish := func(err error) {
		answer(replyVolume(VolumeInfo{}, err))
		a.release(u.Volume)
	}
	r, ok := a.volumes[u.Volume]
	if ok == false {
		finish(nil) // nothing to give back
		return
	}
	i := slices.IndexFunc(r.Info.Claims, func(cl Claim) bool { return cl.Node == node && cl.Target == u.Target })
	if i < 0 {
		finish(nil)
		return
	}
	claim := r.Info.Claims[i]
	remove := func() {
		r.Info.Claims = slices.Delete(slices.Clone(r.Info.Claims), i, i+1)
		finish(a.save(r))
	}
	last := true
	for j, cl := range r.Info.Claims {
		if j != i && cl.Node == node {
			last = false
		}
	}
	conn, info, ok := a.hub.get(r.Info.Plugin)
	if last == false || ok == false || info.Controller == false {
		remove()
		return
	}
	if info.Healthy == false {
		finish(fmt.Errorf("csi: plugin %q is down: %s", r.Info.Plugin, info.Error))
		return
	}
	if info.hasController(capPublish) == false {
		remove()
		return
	}
	req := &csi.ControllerUnpublishVolumeRequest{VolumeId: r.Info.ID, NodeId: claim.NodeID, Secrets: r.Secrets}
	timeout := a.options.CallTimeout
	a.start(a, func() any {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		_, err := csi.NewControllerClient(conn).ControllerUnpublishVolume(ctx, req)
		if notFound(err) {
			return nil
		}
		return err
	}, func(result any) {
		if err, _ := result.(error); err != nil {
			finish(fmt.Errorf("csi: unpublish volume %s from %s: %w", u.Volume, node, err))
			return
		}
		remove()
	})
}

func (a *controllerActor) save(r *VolumeRecord) error {
	if err := a.store.SaveVolume(*r); err != nil {
		return err
	}
	a.volumes[r.Info.Name] = r
	return nil
}

// info is the record as List shows it. Claims are copied: the actor changes
// them.
func (r *VolumeRecord) info() VolumeInfo {
	info := r.Info
	info.Claims = slices.Clone(r.Info.Claims)
	return info
}

// pickCapability returns the first capability whose access mode lets node
// have a claim, besides the others.
func pickCapability(capabilities []Capability, others []Claim, node gen.Atom, readOnly bool) (Capability, error) {
	var first error
	for _, c := range capabilities {
		err := fits(c.AccessMode, others, node, readOnly)
		if err == nil {
			return c, nil
		}
		if first == nil {
			first = err
		}
	}
	if first == nil {
		first = errors.New("no capabilities")
	}
	return Capability{}, first
}

// fits reports why a claim by node is refused under mode, given the other
// claims; nil if it isn't.
func fits(mode AccessMode, others []Claim, node gen.Atom, readOnly bool) error {
	single := mode == SingleNodeWriter || mode == SingleNodeReaderOnly || mode == SingleNodeSingleWriter || mode == SingleNodeMultiWriter
	if single {
		for _, cl := range others {
			if cl.Node != node {
				return fmt.Errorf("%s: mounted on %s", mode, cl.Node)
			}
		}
	}
	if readerOnly(mode) && readOnly == false {
		return fmt.Errorf("%s: read-only", mode)
	}
	if (mode == SingleNodeSingleWriter || mode == MultiNodeSingleWriter) && readOnly == false {
		for _, cl := range others {
			if cl.ReadOnly == false {
				return fmt.Errorf("%s: mounted read-write on %s", mode, cl.Node)
			}
		}
	}
	return nil
}

func readerOnly(mode AccessMode) bool {
	return mode == SingleNodeReaderOnly || mode == MultiNodeReaderOnly
}

func rw(readOnly bool) string {
	if readOnly {
		return "read-only"
	}
	return "read-write"
}

func replyVolume(info VolumeInfo, err error) reply {
	if err != nil {
		return reply{Error: err.Error()}
	}
	if info.Name == "" {
		return reply{}
	}
	return reply{Volumes: []VolumeInfo{info}}
}
