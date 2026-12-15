package rclone

import (
	"time"
)

// State is the state of a mount.
type State string

const (
	// StateMounted: the remote is mounted at the path.
	StateMounted State = "mounted"
	// StateDown: the mount failed or exited; it is mounted again after
	// RetryInterval.
	StateDown State = "down"
	// StateDirect: a drive with no Path, used directly (Files, Storage), not
	// mounted.
	StateDirect State = "direct"
)

// MountInfo describes a mount.
type MountInfo struct {
	Name   string
	Remote string
	Path   string
	State  State
	// Since is when the mount entered its state.
	Since time.Time
	// Error is why the mount is down.
	Error string
	// Uploads are files written through the mount still waiting to be
	// uploaded, or being uploaded (with a VFS cache mode other than off).
	Uploads int
	// Static is set for mounts from Options.Drives.
	Static bool
}

// MountUp is published to EventName when a mount comes up.
type MountUp struct {
	Info MountInfo
}

// MountDown is published to EventName when a mount fails, exits or is
// unmounted.
type MountDown struct {
	Info MountInfo
}
