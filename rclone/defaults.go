package rclone

import (
	"time"

	"ergo.services/ergo/gen"
)

const (
	// Name is the application name.
	Name gen.Atom = "rclone"

	// EventName is the node event the mounter publishes MountUp and MountDown
	// to. Subscribe with Monitor.
	EventName gen.Atom = "rclone"

	// DefaultRetryInterval is how long a mount that failed or exited waits
	// before it is mounted again.
	DefaultRetryInterval = 5 * time.Second
	// DefaultUnmountTimeout bounds a graceful unmount; after it, the mount is
	// detached lazily.
	DefaultUnmountTimeout = 30 * time.Second
	// DefaultCacheSyncTimeout bounds the wait for the VFS cache to upload what
	// was written, before an unmount.
	DefaultCacheSyncTimeout = 2 * time.Minute

	// DefaultRadarInterval is how often the drives are reported to radar
	// (Options.Radar).
	DefaultRadarInterval = 2 * time.Second
	// DefaultCallTimeout is how long Mount, Unmount and List wait for the
	// mounter. Mounting reaches the remote, and unmounting waits for uploads.
	DefaultCallTimeout = 5 * time.Minute

	nameSup     gen.Atom = "rclone_sup"
	nameMounter gen.Atom = "rclone_mounter"
	nameRadar   gen.Atom = "rclone_radar"
)
