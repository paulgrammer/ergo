package rclone

import (
	"context"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"time"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
	"github.com/rclone/rclone/fs/config"
)

func factoryMounter() gen.ProcessBehavior {
	return &mountActor{}
}

// mountActor owns the node's mounts. rclone's config is global to the
// process, so remotes are only ever added and removed here.
type mountActor struct {
	act.Actor

	options Options
	backend mounter
	token   gen.Ref
	// remotes are those from Options, kept for the application's life.
	remotes []string
	mounts  map[string]*entry
	gen     uint64
}

type entry struct {
	spec    Drive
	static  bool
	remotes []string // from spec.Remotes, removed with the mount
	gen     uint64
	live    mounted
	state   State
	since   time.Time
	err     string
}

func (a *mountActor) Init(args ...any) error {
	a.options = args[0].(Options)
	a.backend = a.options.newMounter()
	a.mounts = make(map[string]*entry)

	if a.options.CacheDir != "" {
		if err := config.SetCacheDir(a.options.CacheDir); err != nil {
			return fmt.Errorf("rclone: cache dir: %w", err)
		}
	}
	if a.options.TempDir != "" {
		if err := config.SetTempDir(a.options.TempDir); err != nil {
			return fmt.Errorf("rclone: temp dir: %w", err)
		}
	}

	token, err := a.RegisterEvent(EventName, gen.EventOptions{})
	if err != nil {
		return err
	}
	a.token = token

	if a.options.Config != "" {
		names, err := loadConfig(a.options.Config)
		if err != nil {
			return err
		}
		a.remotes = append(a.remotes, names...)
	}
	names, err := addRemotes(context.Background(), a.options.Remotes)
	if err != nil {
		removeRemotes(a.remotes)
		return err
	}
	a.remotes = append(a.remotes, names...)

	// The ergo backend sends its requests from this node.
	registerNode(a.Node())

	// Mount after Init returns: a slow remote doesn't hold up the node.
	for _, m := range a.options.Drives {
		e := &entry{spec: m, static: true, state: StateDown, since: time.Now()}
		a.mounts[m.Name] = e
		if m.Path == "" {
			e.state = StateDirect
			continue
		}
		a.Send(a.PID(), messageMount{name: m.Name})
	}
	return nil
}

func (a *mountActor) HandleMessage(from gen.PID, message any) error {
	switch m := message.(type) {
	case messageMount:
		e, ok := a.mounts[m.name]
		if ok == false || e.live != nil {
			return nil // unmounted meanwhile, or already back
		}
		if err := a.mount(e); err != nil {
			a.Log().Warning("rclone: mount %s at %s: %s (retrying in %s)", e.spec.Name, e.spec.Path, err, a.options.RetryInterval)
			a.SendAfter(a.PID(), messageMount{name: e.spec.Name}, a.options.RetryInterval)
		}

	case messageFileDone:
		if err := a.SendResponse(m.to, m.ref, m.reply); err != nil {
			a.Log().Debug("rclone: answer a file request: %s", err)
		}
		if a.options.Radar {
			countFileRequest(a, m.drive, m.op, m.reply)
		}

	case messageExited:
		e, ok := a.mounts[m.name]
		if ok == false || e.gen != m.gen || e.live == nil {
			return nil // a mount we unmounted ourselves
		}
		reason := "exited"
		if m.err != nil {
			reason = m.err.Error()
		}
		a.Log().Warning("rclone: mount %s at %s %s, mounting again in %s", e.spec.Name, e.spec.Path, reason, a.options.RetryInterval)
		// Its VFS outlives the FUSE mount: let it upload what was written and
		// stop, and clear a stale mount, before mounting again on the same
		// cache.
		live := e.live
		e.live = nil
		a.setDown(e, reason)
		if err := live.unmount(a.options.CacheSyncTimeout, a.options.UnmountTimeout); err != nil {
			a.Log().Debug("rclone: clean up after %s: %s", e.spec.Path, err)
		}
		a.SendAfter(a.PID(), messageMount{name: e.spec.Name}, a.options.RetryInterval)
	}
	return nil
}

func (a *mountActor) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	local := from.Node == a.Node().Name()
	switch request.(type) {
	case requestMount, requestUnmount, requestList:
		if local == false && allowed(a.options.MountFrom, from.Node) == false {
			return reply{Error: fmt.Sprintf("rclone: %s may not manage drives on %s", from.Node, a.Node().Name())}, nil
		}
	}
	switch r := request.(type) {
	case requestMount:
		info, err := a.add(r.Drive)
		if err != nil {
			return reply{Error: err.Error()}, nil
		}
		return reply{Mounts: []MountInfo{info}}, nil

	case requestUnmount:
		e, ok := a.mounts[r.Name]
		if ok == false {
			return reply{Error: fmt.Sprintf("rclone: no mount named %q", r.Name)}, nil
		}
		err := a.remove(e)
		info := a.info(e)
		if err != nil {
			return reply{Mounts: []MountInfo{info}, Error: err.Error()}, nil
		}
		return reply{Mounts: []MountInfo{info}}, nil

	case requestFile:
		e, ok := a.mounts[r.Drive]
		if ok == false {
			return reply{Error: fmt.Sprintf("rclone: no drive named %q", r.Drive)}, nil
		}
		if local == false && e.spec.mayUse(from.Node, r.Op) == false {
			if a.options.Radar {
				countDenied(a, r.Drive, r.Op)
			}
			return reply{Error: fmt.Sprintf("rclone: %s may not %s on drive %q", from.Node, r.Op, r.Drive)}, nil
		}
		// Remote I/O takes its time: run it aside, so the actor keeps
		// answering, and reply once it's done.
		remote, pid := e.spec.Remote, a.PID()
		go func() {
			out := fileOp(context.Background(), remote, r)
			a.Node().Send(pid, messageFileDone{to: from, ref: ref, drive: r.Drive, op: r.Op, reply: out})
		}()
		return nil, nil

	case requestList:
		var out []MountInfo
		for _, name := range slices.Sorted(maps.Keys(a.mounts)) {
			out = append(out, a.info(a.mounts[name]))
		}
		return reply{Mounts: out}, nil
	}
	return nil, nil
}

func (a *mountActor) Terminate(reason error) {
	for _, name := range slices.Sorted(maps.Keys(a.mounts)) {
		if err := a.remove(a.mounts[name]); err != nil {
			a.Log().Error("rclone: %s", err)
		}
	}
	removeRemotes(a.remotes)
	unregisterNode(a.Node())
}

// add mounts a mount requested at run time. Unlike a static mount, one that
// fails is not kept: the caller gets the error.
func (a *mountActor) add(m Drive) (MountInfo, error) {
	if err := validateMount(m); err != nil {
		return MountInfo{}, err
	}
	if _, taken := a.mounts[m.Name]; taken {
		return MountInfo{}, fmt.Errorf("rclone: a mount named %q exists", m.Name)
	}
	for _, other := range a.mounts {
		if m.Path != "" && filepath.Clean(other.spec.Path) == filepath.Clean(m.Path) {
			return MountInfo{}, fmt.Errorf("rclone: %s is already mounted (%s)", m.Path, other.spec.Name)
		}
	}
	remotes, err := addRemotes(context.Background(), m.Remotes)
	if err != nil {
		return MountInfo{}, err
	}
	e := &entry{spec: m, remotes: remotes, state: StateDown, since: time.Now()}
	a.mounts[m.Name] = e
	if m.Path == "" {
		e.state = StateDirect
		return a.info(e), nil
	}
	if err := a.mount(e); err != nil {
		delete(a.mounts, m.Name)
		removeRemotes(remotes)
		return MountInfo{}, fmt.Errorf("rclone: mount %s at %s: %w", m.Name, m.Path, err)
	}
	return a.info(e), nil
}

func (a *mountActor) mount(e *entry) error {
	o, err := parseOptions(e.spec)
	if err != nil {
		return err
	}
	live, err := a.backend.mount(e.spec, o)
	if err != nil {
		e.err = err.Error()
		return err
	}
	a.gen++
	e.gen, e.live, e.state, e.since, e.err = a.gen, live, StateMounted, time.Now(), ""
	a.Log().Info("rclone: mounted %s at %s", e.spec.Remote, e.spec.Path)
	a.publish(MountUp{Info: a.info(e)})

	pid, name, gen := a.PID(), e.spec.Name, e.gen
	go func() {
		err := <-live.done()
		a.Node().Send(pid, messageExited{name: name, gen: gen, err: err})
	}()
	return nil
}

// remove unmounts a mount and forgets it, with its own remotes.
func (a *mountActor) remove(e *entry) error {
	delete(a.mounts, e.spec.Name)
	defer removeRemotes(e.remotes)
	if e.live == nil {
		return nil
	}
	live := e.live
	e.live = nil
	err := live.unmount(a.options.CacheSyncTimeout, a.options.UnmountTimeout)
	a.setDown(e, "unmounted")
	if err != nil {
		return fmt.Errorf("rclone: unmount %s: %w", e.spec.Path, err)
	}
	a.Log().Info("rclone: unmounted %s", e.spec.Path)
	return nil
}

func (a *mountActor) setDown(e *entry, reason string) {
	e.state, e.since, e.err = StateDown, time.Now(), reason
	a.publish(MountDown{Info: a.info(e)})
}

func (a *mountActor) info(e *entry) MountInfo {
	info := MountInfo{
		Name:   e.spec.Name,
		Remote: e.spec.Remote,
		Path:   e.spec.Path,
		State:  e.state,
		Since:  e.since,
		Error:  e.err,
		Static: e.static,
	}
	if e.live != nil {
		info.Uploads = e.live.uploads()
	}
	return info
}

func (a *mountActor) publish(message any) {
	if err := a.SendEvent(EventName, a.token, message); err != nil {
		a.Log().Warning("rclone: publish %T: %s", message, err)
	}
}
