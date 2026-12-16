package rclone

import (
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"ergo.services/ergo/gen"
)

// Options configures the rclone application.
type Options struct {
	// Remotes are rclone remotes by name, kept in memory - nothing is read
	// from or written to an rclone.conf. Passwords are given in plain text;
	// they are obscured the way rclone stores them.
	Remotes map[string]Remote
	// Config is the text of an rclone.conf, for remotes already set up with
	// `rclone config` (its passwords are already obscured). Loaded before
	// Remotes.
	Config string

	// Mounts are mounted when the application starts, and mounted again if
	// they exit. More can be mounted at run time with Mount.
	Drives []Drive

	// CacheDir is rclone's cache directory, which holds the VFS cache.
	// Default: rclone's (~/.cache/rclone).
	CacheDir string
	// TempDir is rclone's temporary directory. Default: the system's.
	TempDir string

	// MountFrom are the other nodes allowed to mount, unmount and list drives
	// on this node (MountOn, UnmountOn, ListOn): regular expressions matched
	// against the node name, like "^controller@". Default (nil): every node
	// that connected. An empty, non-nil list allows none.
	MountFrom []string

	// RetryInterval is how long a mount that failed or exited waits before it
	// is mounted again. Default: DefaultRetryInterval.
	RetryInterval time.Duration
	// UnmountTimeout bounds a graceful unmount; after it the mount is
	// detached lazily. Default: DefaultUnmountTimeout.
	UnmountTimeout time.Duration
	// CacheSyncTimeout bounds the wait for the VFS cache to upload what was
	// written before an unmount. Default: DefaultCacheSyncTimeout.
	CacheSyncTimeout time.Duration

	// Radar reports the drives to the radar application
	// (ergo.services/application/radar), which must run on the node too: a
	// readiness signal per mounted drive ("rclone_<name>", down while the
	// drive is), and Prometheus metrics. List radar before rclone in the
	// node's Applications. Off by default.
	Radar bool
	// RadarInterval is how often the drives are reported. Default:
	// DefaultRadarInterval.
	RadarInterval time.Duration

	// newMounter replaces the FUSE mounter in tests.
	newMounter func() mounter
}

// Access lists the other nodes that may use a drive's files: regular
// expressions matched against the node name, like "^reader@" or
// "@worker-[0-9]+$". The node that has the drive always may. The
// credentials stay on that node: the others only send it requests.
type Access struct {
	// Read may Read, Stat and List.
	Read []string
	// Write may also Write and Remove.
	Write []string
}

// Remote is an rclone remote: a backend type and its parameters, as in a
// section of rclone.conf.
type Remote struct {
	// Type is the backend, e.g. "s3", "sftp", "drive". It must be compiled in
	// (see the build tags in the README).
	Type string
	// Params are the backend's options, e.g. "provider", "endpoint",
	// "access_key_id" for s3.
	Params map[string]string
}

// Drive is a remote path known by name on a node: used directly through
// Files and Storage, and mounted at a local directory if Path is set.
type Drive struct {
	// Name identifies the mount on its node.
	Name string
	// Remote is what to mount: "remote:path" with a remote from Options or
	// from Remotes below, or an on-the-fly remote such as ":memory:" or
	// ":s3,provider=Minio,endpoint='http://host:9000':bucket".
	Remote string
	// Path is the local directory to mount at. It is created if missing.
	// Leave it empty for a drive used directly - through Files or Storage,
	// with no FUSE - which is the default.
	Path string
	// Options are rclone options by name, as rclone's flags without the
	// leading dashes ("vfs-cache-mode" or "vfs_cache_mode"): mount options
	// (allow_other, uid, ...), VFS options (vfs_cache_mode, dir_cache_time,
	// ...) and global options (transfers, ...), which apply to this mount
	// only.
	Options map[string]string
	// ReadOnly mounts the remote read-only.
	ReadOnly bool
	// Method is the FUSE implementation: "mount" or "mount2". Default:
	// rclone's choice for the platform.
	Method string
	// Access decides which other nodes may use the drive's files (Files).
	// Default (nil): every node that connected (it passed the cookie check).
	Access *Access
	// Remotes are remotes only this mount uses. They are added for it and
	// removed when it is unmounted. A name already in use is refused.
	Remotes map[string]Remote
}

func applyDefaults(o Options) Options {
	if o.RetryInterval <= 0 {
		o.RetryInterval = DefaultRetryInterval
	}
	if o.UnmountTimeout <= 0 {
		o.UnmountTimeout = DefaultUnmountTimeout
	}
	if o.CacheSyncTimeout <= 0 {
		o.CacheSyncTimeout = DefaultCacheSyncTimeout
	}
	if o.RadarInterval <= 0 {
		o.RadarInterval = DefaultRadarInterval
	}
	if o.newMounter == nil {
		o.newMounter = newFuseMounter
	}
	return o
}

func validate(o Options) error {
	for name, r := range o.Remotes {
		if err := validateRemote(name, r); err != nil {
			return err
		}
	}
	if err := validPatterns("MountFrom", o.MountFrom); err != nil {
		return err
	}
	names := make(map[string]bool)
	paths := make(map[string]bool)
	for _, m := range o.Drives {
		if err := validateMount(m); err != nil {
			return err
		}
		if names[m.Name] {
			return fmt.Errorf("rclone: two mounts are named %q", m.Name)
		}
		names[m.Name] = true
		if m.Path == "" {
			continue
		}
		p := filepath.Clean(m.Path)
		if paths[p] {
			return fmt.Errorf("rclone: two mounts at %s", p)
		}
		paths[p] = true
	}
	return nil
}

func validateRemote(name string, r Remote) error {
	if name == "" || strings.ContainsAny(name, ":/\\ ") {
		return fmt.Errorf("rclone: invalid remote name %q", name)
	}
	if r.Type == "" {
		return fmt.Errorf("rclone: remote %q has no Type", name)
	}
	return nil
}

func validateMount(m Drive) error {
	if m.Name == "" {
		return errors.New("rclone: a mount needs a Name")
	}
	if strings.Contains(m.Remote, ":") == false {
		return fmt.Errorf("rclone: mount %q: Remote %q is not \"remote:path\"", m.Name, m.Remote)
	}
	if m.Path != "" && filepath.IsAbs(m.Path) == false {
		return fmt.Errorf("rclone: mount %q: Path %q is not absolute", m.Name, m.Path)
	}
	if a := m.Access; a != nil {
		if err := validPatterns("Access.Read", a.Read); err != nil {
			return fmt.Errorf("rclone: mount %q: %w", m.Name, err)
		}
		if err := validPatterns("Access.Write", a.Write); err != nil {
			return fmt.Errorf("rclone: mount %q: %w", m.Name, err)
		}
	}
	for name, r := range m.Remotes {
		if err := validateRemote(name, r); err != nil {
			return fmt.Errorf("rclone: mount %q: %w", m.Name, err)
		}
	}
	if _, err := parseOptions(m); err != nil {
		return fmt.Errorf("rclone: mount %q: %w", m.Name, err)
	}
	return nil
}

func validPatterns(field string, patterns []string) error {
	for _, p := range patterns {
		if _, err := regexp.Compile(p); err != nil {
			return fmt.Errorf("rclone: %s: %w", field, err)
		}
	}
	return nil
}

// allowed reports whether node matches one of patterns. A nil list allows
// every node.
func allowed(patterns []string, node gen.Atom) bool {
	if patterns == nil {
		return true
	}
	for _, p := range patterns {
		if ok, _ := regexp.MatchString(p, string(node)); ok {
			return true
		}
	}
	return false
}

// mayUse reports whether node may run op on the drive's files.
func (d Drive) mayUse(node gen.Atom, op string) bool {
	if d.Access == nil {
		return true
	}
	if op == opWrite || op == opRemove || op == opMkdir || op == opRmdir {
		return matchesAny(d.Access.Write, node)
	}
	return matchesAny(d.Access.Read, node) || matchesAny(d.Access.Write, node)
}

func matchesAny(patterns []string, node gen.Atom) bool {
	return patterns != nil && allowed(patterns, node)
}
