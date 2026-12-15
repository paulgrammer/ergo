package rclone

// The rclone glue: remotes in rclone's in-memory config, and mounts through
// rclone's mountlib - rclone as a library, no rclone binary, no rclone.conf.

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/rclone/rclone/cmd/mountlib"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/config/configstruct"
	"github.com/rclone/rclone/fs/rc"
	"github.com/rclone/rclone/vfs/vfscommon"
)

// options are a mount's Options sorted by what they configure.
type options struct {
	mount  map[string]string // mountlib.OptionsInfo
	vfs    map[string]string // vfscommon.OptionsInfo
	global map[string]string // fs.ConfigOptionsInfo, for this mount only
}

// parseOptions sorts a mount's options and refuses unknown ones.
func parseOptions(m Drive) (options, error) {
	o := options{mount: map[string]string{}, vfs: map[string]string{}, global: map[string]string{}}
	for key, value := range m.Options {
		name := strings.ReplaceAll(strings.TrimLeft(key, "-"), "-", "_")
		known := false
		if mountlib.OptionsInfo.Get(name) != nil {
			o.mount[name], known = value, true
		}
		if vfscommon.OptionsInfo.Get(name) != nil {
			o.vfs[name], known = value, true
		}
		if fs.ConfigOptionsInfo.Get(name) != nil {
			o.global[name], known = value, true
		}
		if known == false {
			return options{}, fmt.Errorf("unknown rclone option %q", key)
		}
	}
	if v, ok := o.mount["daemon"]; ok && v != "false" {
		return options{}, errors.New("the daemon option starts a second process; it isn't supported here")
	}
	if m.ReadOnly {
		o.vfs["read_only"] = "true"
	}
	return o, nil
}

// setOptions fills opt with the defaults of info (including any set through
// RCLONE_* environment variables) overridden by values.
func setOptions(info fs.Options, values map[string]string, opt any) error {
	defaults := fs.ConfigMap("", info, "", nil)
	merged := configmap.Simple{}
	for _, o := range info {
		if v, ok := defaults.Get(o.Name); ok {
			merged.Set(o.Name, v)
		}
	}
	for k, v := range values {
		merged.Set(k, v)
	}
	return configstruct.Set(merged, opt)
}

// addRemotes puts remotes into rclone's in-memory config. A name already in
// use is refused, so one mount can't replace another's remote.
func addRemotes(ctx context.Context, remotes map[string]Remote) ([]string, error) {
	var added []string
	for _, name := range slices.Sorted(maps.Keys(remotes)) {
		r := remotes[name]
		if config.LoadedData().HasSection(name) {
			removeRemotes(added)
			return nil, fmt.Errorf("rclone: remote %q already exists", name)
		}
		if _, err := fs.Find(r.Type); err != nil {
			removeRemotes(added)
			return nil, fmt.Errorf("rclone: remote %q: backend %q is not compiled in (build with -tags rclone_all_backends for every backend): %w", name, r.Type, err)
		}
		params := rc.Params{}
		for k, v := range r.Params {
			params[k] = v
		}
		// Non-interactive: no prompts, no OAuth browser flow. Passwords are
		// obscured as rclone stores them.
		if _, err := config.CreateRemote(ctx, name, r.Type, params, config.UpdateRemoteOpt{NonInteractive: true}); err != nil {
			removeRemotes(append(added, name))
			return nil, fmt.Errorf("rclone: remote %q: %w", name, err)
		}
		added = append(added, name)
	}
	return added, nil
}

// loadConfig puts the remotes of an rclone.conf text into rclone's in-memory
// config, values as they are.
func loadConfig(text string) ([]string, error) {
	var names []string
	section := ""
	scanner := bufio.NewScanner(strings.NewReader(text))
	for n := 1; scanner.Scan(); n++ {
		line := strings.TrimSpace(scanner.Text())
		switch {
		case line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, ";"):
		case strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]"):
			section = strings.TrimSpace(line[1 : len(line)-1])
			if config.LoadedData().HasSection(section) {
				removeRemotes(names)
				return nil, fmt.Errorf("rclone: config: remote %q already exists", section)
			}
			names = append(names, section)
		default:
			key, value, ok := strings.Cut(line, "=")
			if ok == false || section == "" {
				removeRemotes(names)
				return nil, fmt.Errorf("rclone: config line %d: expected \"key = value\" in a [remote] section", n)
			}
			config.LoadedData().SetValue(section, strings.TrimSpace(key), strings.TrimSpace(value))
		}
	}
	return names, scanner.Err()
}

func removeRemotes(names []string) {
	for _, name := range names {
		config.LoadedData().DeleteSection(name)
	}
}

// mounter mounts; the FUSE one in production, a fake in tests.
type mounter interface {
	mount(m Drive, o options) (mounted, error)
}

// mounted is a live mount.
type mounted interface {
	// done delivers once when the mount ends, whatever the cause.
	done() <-chan error
	// uploads is the number of files waiting for or in upload.
	uploads() int
	// unmount waits up to syncTimeout for uploads, then unmounts, detaching
	// lazily if a graceful unmount takes longer than timeout.
	unmount(syncTimeout, timeout time.Duration) error
}

type fuseMounter struct{}

func newFuseMounter() mounter { return fuseMounter{} }

func (fuseMounter) mount(m Drive, o options) (mounted, error) {
	// The mount lives longer than any request: a token refresh, say, needs a
	// context for the mount's whole life. Global options apply to this
	// mount's context only.
	ctx, cancel := context.WithCancel(context.Background())
	ctx, ci := fs.AddConfig(ctx)
	ok := false
	defer func() {
		if ok == false {
			cancel()
		}
	}()

	if len(o.global) > 0 {
		if err := configstruct.Set(configmap.Simple(o.global), ci); err != nil {
			return nil, fmt.Errorf("options: %w", err)
		}
		if err := ci.Reload(ctx); err != nil {
			return nil, fmt.Errorf("options: %w", err)
		}
	}
	mountOpt := new(mountlib.Options)
	if err := setOptions(mountlib.OptionsInfo, o.mount, mountOpt); err != nil {
		return nil, fmt.Errorf("mount options: %w", err)
	}
	if mountOpt.DeviceName == "" {
		mountOpt.DeviceName = m.Remote
	}
	vfsOpt := new(vfscommon.Options)
	if err := setOptions(vfscommon.OptionsInfo, o.vfs, vfsOpt); err != nil {
		return nil, fmt.Errorf("vfs options: %w", err)
	}

	method, mountFn := mountlib.ResolveMountMethod(m.Method)
	if mountFn == nil {
		return nil, fmt.Errorf("no FUSE mount method %q on this platform", m.Method)
	}

	if err := os.MkdirAll(m.Path, 0o755); err != nil {
		// A stale mount left by a process that died answers "transport
		// endpoint is not connected": detach it and try again.
		detach(m.Path)
		if err := os.MkdirAll(m.Path, 0o755); err != nil {
			return nil, err
		}
	}
	f, err := fs.NewFs(ctx, m.Remote)
	if err != nil {
		return nil, fmt.Errorf("remote %s: %w", m.Remote, err)
	}
	mp := mountlib.NewMountPoint(mountFn, m.Path, f, mountOpt, vfsOpt)
	mp.Ctx = ctx
	if _, err := mp.Mount(); err != nil {
		return nil, fmt.Errorf("%s: %w", method, err)
	}

	h := &fuseMount{mp: mp, cancel: cancel, path: m.Path, ended: make(chan error, 1)}
	go func() { h.ended <- <-mp.ErrChan }()
	ok = true
	return h, nil
}

type fuseMount struct {
	mp     *mountlib.MountPoint
	cancel context.CancelFunc
	path   string
	ended  chan error
}

func (h *fuseMount) done() <-chan error { return h.ended }

func (h *fuseMount) uploads() int {
	disk, ok := h.mp.VFS.Stats()["diskCache"].(rc.Params)
	if ok == false {
		return 0
	}
	inProgress, _ := disk["uploadsInProgress"].(int)
	queued, _ := disk["uploadsQueued"].(int)
	return inProgress + queued
}

func (h *fuseMount) unmount(syncTimeout, timeout time.Duration) error {
	defer h.cancel()

	// Let what was written reach the remote first.
	deadline := time.Now().Add(syncTimeout)
	for h.uploads() > 0 && time.Now().Before(deadline) {
		time.Sleep(time.Second)
	}
	pending := h.uploads()

	// A graceful unmount can hang on a stuck upload: bound it, then detach.
	result := make(chan error, 1)
	go func() { result <- h.mp.Unmount() }()
	var err error
	select {
	case err = <-result:
	case <-time.After(timeout):
		err = fmt.Errorf("unmount took longer than %s", timeout)
	}
	if err != nil {
		detach(h.path)
	}
	h.mp.VFS.Shutdown()
	if pending > 0 {
		return errors.Join(err, fmt.Errorf("unmounted with %d files not uploaded", pending))
	}
	return err
}
