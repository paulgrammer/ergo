package csi

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
	"github.com/container-storage-interface/spec/lib/go/csi"
)

func factoryNode() gen.ProcessBehavior {
	return &nodeActor{}
}

// messageReconcile has the node actor clean up the mounts that are
// releasing: gone at start, or unmounted with the claim not given back.
type messageReconcile struct{}

// nodeActor owns the node's mounts: it claims volumes from the controller
// node, stages and publishes them with the node plugins, and keeps the mount
// table. It also publishes the node's events. Operations on one volume run
// one at a time, in the order they came.
type nodeActor struct {
	act.Actor
	jobs

	options    Options
	hub        *hub
	store      Store
	token      gen.Ref
	controller gen.Atom
	mounts     map[string]*MountInfo // by target
	// gone are mounts found gone at start: they are unpublished and
	// unstaged, as far as possible, before their claim is given back.
	gone map[string]bool
	// cleaning are the targets a cleanup is queued or running for.
	cleaning map[string]bool
	retrying bool
}

func (a *nodeActor) Init(args ...any) error {
	a.options, a.hub, a.store = args[0].(Options), args[1].(*hub), args[2].(Store)
	a.jobs = newJobs()
	a.mounts = map[string]*MountInfo{}
	a.gone = map[string]bool{}
	a.cleaning = map[string]bool{}
	a.controller = a.options.Controller
	if a.controller == "" {
		a.controller = a.Node().Name()
	}

	token, err := a.RegisterEvent(EventName, gen.EventOptions{})
	if err != nil {
		return err
	}
	a.token = token

	// The mounts of an earlier run: those still there are kept; for the
	// others, the claim is given back.
	mounts, err := a.store.LoadMounts()
	if err != nil {
		return err
	}
	releasing := false
	for _, m := range mounts {
		a.mounts[m.Target] = &m
		switch {
		case m.State == MountReleasing:
		case m.State == MountReady && exists(m.Target):
			continue
		default:
			a.Log().Info("csi: volume %s at %s is gone since the last run; releasing it", m.Volume, m.Target)
			m.State, m.Since, m.Error = MountReleasing, time.Now(), "gone since the last run"
			a.gone[m.Target] = true
		}
		releasing = true
	}
	if releasing {
		if err := a.save(); err != nil {
			return err
		}
		a.Send(a.PID(), messageReconcile{})
	}
	setController(a.Node().Name(), a.controller)
	return nil
}

func (a *nodeActor) HandleMessage(from gen.PID, message any) error {
	switch m := message.(type) {
	case messageDone:
		a.done(m)

	case messagePlugin:
		if m.info.Healthy {
			a.publish(PluginUp{Info: m.info})
			a.reconcile()
		} else {
			a.publish(PluginDown{Info: m.info})
		}

	case messageReconcile:
		a.retrying = false
		a.reconcile()
	}
	return nil
}

func (a *nodeActor) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	local := from.Node == a.Node().Name()
	switch request.(type) {
	case requestMount, requestUnmount, requestMounts:
		if local == false && allowed(a.options.ManageFrom, from.Node) == false {
			return reply{Error: fmt.Sprintf("csi: %s may not manage mounts on %s", from.Node, a.Node().Name())}, nil
		}
	}
	answer := func(r reply) {
		if err := a.SendResponse(from, ref, r); err != nil {
			a.Log().Debug("csi: answer %s: %s", from, err)
		}
	}

	switch r := request.(type) {
	case requestMount:
		if validName(r.Volume) == false || filepath.IsAbs(r.Target) == false {
			return reply{Error: fmt.Sprintf("csi: mount %q at %q: needs a volume name and an absolute target", r.Volume, r.Target)}, nil
		}
		a.serial(r.Volume, func() { a.mount(r, answer) })
		return nil, nil

	case requestUnmount:
		a.serial(r.Volume, func() { a.unmount(r, answer) })
		return nil, nil

	case requestMounts:
		var out []MountInfo
		for _, target := range slices.Sorted(maps.Keys(a.mounts)) {
			out = append(out, *a.mounts[target])
		}
		return reply{Mounts: out}, nil

	case requestPlugins:
		return reply{Plugins: a.hub.list()}, nil
	}
	return nil, nil
}

func (a *nodeActor) Terminate(reason error) {
	clearController(a.Node().Name())
}

// mount claims a volume, then stages and publishes it at the target. It runs
// under serial(volume).
func (a *nodeActor) mount(r requestMount, answer func(reply)) {
	finish := func(out reply) {
		answer(out)
		a.release(r.Volume)
	}
	target := filepath.Clean(r.Target)
	if m, ok := a.mounts[target]; ok {
		if m.Volume == r.Volume && m.State == MountReady && m.ReadOnly == r.ReadOnly {
			finish(reply{Mounts: []MountInfo{*m}})
			return
		}
		finish(reply{Error: fmt.Sprintf("csi: %s is in use (volume %s, %s)", target, m.Volume, m.State)})
		return
	}
	plugins := a.nodePlugins()
	if len(plugins) == 0 {
		finish(reply{Error: fmt.Sprintf("csi: no node plugin is up on %s", a.Node().Name())})
		return
	}
	// Recorded before the claim, so a crash leaves something to release.
	m := &MountInfo{Volume: r.Volume, Target: target, ReadOnly: r.ReadOnly, State: MountPending, Since: time.Now()}
	a.mounts[target] = m
	if err := a.save(); err != nil {
		delete(a.mounts, target)
		finish(reply{Error: err.Error()})
		return
	}

	w := mountWork{
		node:       a.Node(),
		controller: a.controller,
		hub:        a.hub,
		options:    a.options,
		claim:      requestClaim{Volume: r.Volume, Target: target, ReadOnly: r.ReadOnly, Plugins: plugins},
		staged:     a.stagedAt(r.Volume, target),
	}
	a.start(a, func() any { return w.run() }, func(result any) {
		res := result.(mountResult)
		if res.err != nil {
			delete(a.mounts, target)
			if err := a.save(); err != nil {
				a.Log().Error("csi: %s", err)
			}
			finish(reply{Error: res.err.Error()})
			return
		}
		m.Plugin, m.ID, m.Staging, m.Capability = res.grant.Volume.Plugin, res.grant.Volume.ID, res.staging, res.grant.Capability
		m.State, m.Since = MountReady, time.Now()
		if err := a.save(); err != nil {
			a.Log().Error("csi: %s", err)
		}
		a.Log().Info("csi: mounted volume %s at %s", m.Volume, m.Target)
		a.publish(VolumeMounted{Info: *m})
		finish(reply{Mounts: []MountInfo{*m}})
	})
}

// unmount unpublishes a volume from the target, unstages it if no other
// target has it, and gives the claim back. It runs under serial(volume).
func (a *nodeActor) unmount(r requestUnmount, answer func(reply)) {
	finish := func(err error) {
		if err != nil {
			answer(reply{Error: err.Error()})
		} else {
			answer(reply{})
		}
		a.release(r.Volume)
	}
	target := filepath.Clean(r.Target)
	m, ok := a.mounts[target]
	if ok == false || m.Volume != r.Volume {
		finish(fmt.Errorf("csi: volume %q is not mounted at %s", r.Volume, target))
		return
	}
	if m.State == MountReleasing {
		finish(nil) // unmounted; the claim follows
		return
	}
	conn, info, ok := a.hub.get(m.Plugin)
	if ok == false || info.Healthy == false {
		finish(fmt.Errorf("csi: plugin %q is down on %s", m.Plugin, a.Node().Name()))
		return
	}
	unstage := m.Staging != "" && a.stagedAt(m.Volume, target) == ""
	id, staging, timeout := m.ID, m.Staging, a.options.CallTimeout
	node, controller := a.Node(), a.controller
	type result struct{ nodeErr, releaseErr error }
	a.start(a, func() any {
		ctx, cancel := context.WithTimeout(context.Background(), 2*timeout)
		defer cancel()
		if err := unpublish(ctx, csi.NewNodeClient(conn), id, target, staging, unstage); err != nil {
			return result{nodeErr: err}
		}
		return result{releaseErr: callRelease(node, controller, requestRelease{Volume: r.Volume, Target: target}, timeout)}
	}, func(v any) {
		res := v.(result)
		if res.nodeErr != nil {
			m.Error = res.nodeErr.Error()
			finish(fmt.Errorf("csi: unmount volume %s from %s: %w", r.Volume, target, res.nodeErr))
			return
		}
		a.Log().Info("csi: unmounted volume %s from %s", m.Volume, m.Target)
		a.publish(VolumeUnmounted{Info: *m})
		if res.releaseErr != nil {
			a.Log().Warning("csi: volume %s: release the claim: %s (retrying in %s)", m.Volume, res.releaseErr, a.options.RetryInterval)
			m.State, m.Since, m.Error = MountReleasing, time.Now(), res.releaseErr.Error()
			if err := a.save(); err != nil {
				a.Log().Error("csi: %s", err)
			}
			a.retryLater()
			finish(nil)
			return
		}
		delete(a.mounts, target)
		finish(a.save())
	})
}

// reconcile queues a cleanup for each releasing mount.
func (a *nodeActor) reconcile() {
	for _, target := range slices.Sorted(maps.Keys(a.mounts)) {
		m := a.mounts[target]
		if m.State != MountReleasing || a.cleaning[target] {
			continue
		}
		a.cleaning[target] = true
		volume := m.Volume
		a.serial(volume, func() { a.cleanup(target, volume) })
	}
}

// cleanup unpublishes and unstages a mount gone since the last run, if the
// plugin is up, and gives its claim back. It runs under serial(volume).
func (a *nodeActor) cleanup(target, volume string) {
	finish := func() {
		delete(a.cleaning, target)
		a.release(volume)
	}
	m, ok := a.mounts[target]
	if ok == false || m.State != MountReleasing {
		finish()
		return
	}
	nodeSteps := a.gone[target] && m.ID != ""
	var nodeClient csi.NodeClient
	staging, unstage := m.Staging, false
	if nodeSteps {
		conn, info, ok := a.hub.get(m.Plugin)
		if ok == false || info.Healthy == false {
			finish()
			a.retryLater() // when the plugin is up
			return
		}
		nodeClient = csi.NewNodeClient(conn)
		unstage = staging != "" && a.stagedAt(volume, target) == ""
	}
	id, timeout, node, controller := m.ID, a.options.CallTimeout, a.Node(), a.controller
	a.start(a, func() any {
		if nodeSteps {
			ctx, cancel := context.WithTimeout(context.Background(), 2*timeout)
			defer cancel()
			if err := unpublish(ctx, nodeClient, id, target, staging, unstage); err != nil {
				return err
			}
		}
		return callRelease(node, controller, requestRelease{Volume: volume, Target: target}, timeout)
	}, func(v any) {
		if err, _ := v.(error); err != nil {
			a.Log().Warning("csi: volume %s at %s: release: %s (retrying in %s)", volume, target, err, a.options.RetryInterval)
			m.Error = err.Error()
			finish()
			a.retryLater()
			return
		}
		if a.gone[target] {
			delete(a.gone, target)
			a.publish(VolumeUnmounted{Info: *m})
		}
		delete(a.mounts, target)
		if err := a.save(); err != nil {
			a.Log().Error("csi: %s", err)
		}
		finish()
	})
}

func (a *nodeActor) retryLater() {
	if a.retrying {
		return
	}
	a.retrying = true
	a.SendAfter(a.PID(), messageReconcile{}, a.options.RetryInterval)
}

// stagedAt returns where volume is staged for another of its targets than
// except; empty if it isn't.
func (a *nodeActor) stagedAt(volume, except string) string {
	for target, m := range a.mounts {
		if target != except && m.Volume == volume && m.State == MountReady && m.Staging != "" {
			return m.Staging
		}
	}
	return ""
}

// nodePlugins are the healthy node plugins, as a claim describes them.
func (a *nodeActor) nodePlugins() []nodePlugin {
	var out []nodePlugin
	for _, p := range a.hub.list() {
		if p.Healthy && p.Node {
			out = append(out, nodePlugin{Plugin: p.Name, NodeID: p.NodeID, Topology: p.Topology})
		}
	}
	return out
}

func (a *nodeActor) save() error {
	var out []MountInfo
	for _, target := range slices.Sorted(maps.Keys(a.mounts)) {
		out = append(out, *a.mounts[target])
	}
	return a.store.SaveMounts(out)
}

func (a *nodeActor) publish(message any) {
	if err := a.SendEvent(EventName, a.token, message); err != nil {
		a.Log().Warning("csi: publish %T: %s", message, err)
	}
}

// mountWork is a mount's claim, stage and publish, run in a goroutine with
// what it needs copied from the actor.
type mountWork struct {
	node       gen.Node
	controller gen.Atom
	hub        *hub
	options    Options
	claim      requestClaim
	// staged is where the volume is staged for another target already.
	staged string
}

type mountResult struct {
	grant   grant
	staging string
	err     error
}

func (w mountWork) run() mountResult {
	timeout := w.options.CallTimeout
	g, err := callClaim(w.node, w.controller, w.claim, timeout)
	if err != nil {
		return mountResult{err: err}
	}
	undo := func(err error) mountResult {
		if rerr := callRelease(w.node, w.controller, requestRelease{Volume: w.claim.Volume, Target: w.claim.Target}, timeout); rerr != nil {
			err = fmt.Errorf("%w (and the claim is not released: %s)", err, rerr)
		}
		return mountResult{err: err}
	}
	v := g.Volume
	if err := checkTarget(w.options, v.Plugin, w.claim.Target); err != nil {
		return undo(err)
	}
	conn, info, ok := w.hub.get(v.Plugin)
	if ok == false || info.Healthy == false || info.Node == false {
		return undo(fmt.Errorf("csi: node plugin %q is not up on %s", v.Plugin, w.node.Name()))
	}
	node := csi.NewNodeClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 2*timeout)
	defer cancel()

	capability := specCapability(g.Capability)
	staging, stagedNow := "", false
	if info.hasNode(capStage) {
		staging = w.staged
		if staging == "" {
			staging = filepath.Join(w.options.StateDir, "staging", v.Plugin, v.Name)
			if err := os.MkdirAll(staging, 0o750); err != nil {
				return undo(fmt.Errorf("csi: stage volume %s: %w", v.Name, err))
			}
			_, err := node.NodeStageVolume(ctx, &csi.NodeStageVolumeRequest{
				VolumeId:          v.ID,
				PublishContext:    g.PublishContext,
				StagingTargetPath: staging,
				VolumeCapability:  capability,
				Secrets:           g.Secrets,
				VolumeContext:     v.Context,
			})
			if err != nil {
				return undo(fmt.Errorf("csi: stage volume %s: %w", v.Name, err))
			}
			stagedNow = true
		}
	}
	if err := os.MkdirAll(filepath.Dir(w.claim.Target), 0o755); err != nil {
		return undo(fmt.Errorf("csi: publish volume %s: %w", v.Name, err))
	}
	_, err = node.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		VolumeId:          v.ID,
		PublishContext:    g.PublishContext,
		StagingTargetPath: staging,
		TargetPath:        w.claim.Target,
		VolumeCapability:  capability,
		Readonly:          w.claim.ReadOnly,
		Secrets:           g.Secrets,
		VolumeContext:     v.Context,
	})
	if err != nil {
		err = fmt.Errorf("csi: publish volume %s at %s: %w", v.Name, w.claim.Target, err)
		if stagedNow {
			if _, uerr := node.NodeUnstageVolume(ctx, &csi.NodeUnstageVolumeRequest{VolumeId: v.ID, StagingTargetPath: staging}); uerr != nil {
				err = fmt.Errorf("%w (and unstage: %s)", err, uerr)
			}
		}
		return undo(err)
	}
	if w.claim.ReadOnly && optionsPlugin(w.options, v.Plugin).Image != "" {
		// The plugin's container made the mount read-only in its own copy:
		// the copy propagated to the node keeps only the mount, not the
		// flag.
		if err := remountReadOnly(w.claim.Target); err != nil {
			err = fmt.Errorf("csi: publish volume %s at %s: make the node's mount read-only: %w", v.Name, w.claim.Target, err)
			if uerr := unpublish(ctx, node, v.ID, w.claim.Target, staging, stagedNow); uerr != nil {
				err = fmt.Errorf("%w (and %s)", err, uerr)
			}
			return undo(err)
		}
	}
	return mountResult{grant: g, staging: staging}
}

// unpublish unpublishes a volume from target and, if unstage is set,
// unstages it. A plugin that doesn't know the volume any more has nothing to
// undo.
func unpublish(ctx context.Context, node csi.NodeClient, id, target, staging string, unstage bool) error {
	_, err := node.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: id, TargetPath: target})
	if err != nil && notFound(err) == false {
		return fmt.Errorf("unpublish: %w", err)
	}
	if unstage == false {
		return nil
	}
	_, err = node.NodeUnstageVolume(ctx, &csi.NodeUnstageVolumeRequest{VolumeId: id, StagingTargetPath: staging})
	if err != nil && notFound(err) == false {
		return fmt.Errorf("unstage: %w", err)
	}
	return nil
}

func callClaim(node gen.Node, controller gen.Atom, req requestClaim, timeout time.Duration) (grant, error) {
	r, err := callController(node, controller, req, timeout)
	if err != nil {
		return grant{}, err
	}
	return r.Grant, nil
}

func callRelease(node gen.Node, controller gen.Atom, req requestRelease, timeout time.Duration) error {
	_, err := callController(node, controller, req, timeout)
	return err
}

// callController calls the controller from a goroutine. The controller may
// make a plugin call before it answers.
func callController(node gen.Node, controller gen.Atom, request any, timeout time.Duration) (reply, error) {
	to := gen.ProcessID{Name: nameController, Node: controller}
	v, err := node.CallWithTimeout(to, request, int((timeout + 10*time.Second).Seconds()))
	if err != nil {
		if errors.Is(err, gen.ErrProcessUnknown) {
			return reply{}, fmt.Errorf("csi: no controller running on %s", controller)
		}
		return reply{}, fmt.Errorf("csi: controller %s: %w", controller, err)
	}
	r, ok := v.(reply)
	if ok == false {
		return reply{}, errors.New("csi: unexpected reply from the controller")
	}
	if r.Error != "" {
		return r, errors.New(r.Error)
	}
	return r, nil
}

func exists(path string) bool {
	_, err := os.Lstat(path)
	return err == nil
}
