package rclone

import (
	"errors"

	"ergo.services/ergo/gen"
)

var (
	// ErrNotRunning is returned when the rclone application doesn't run on
	// the node.
	ErrNotRunning = errors.New("rclone: the application is not running")

	errNoOptions = errors.New("rclone: missing options in the application env")
)

// Mount adds a drive on the local node, and mounts it if it has a Path,
// returning once it is up.
func Mount(process gen.Process, m Drive) (MountInfo, error) {
	return MountOn(process, process.Node().Name(), m)
}

// MountOn adds (and mounts) a drive on another node running the application. Remotes the mount
// needs travel with it in Drive.Remotes.
func MountOn(process gen.Process, node gen.Atom, m Drive) (MountInfo, error) {
	mounts, err := call(process, node, requestMount{Drive: m})
	if err != nil {
		return MountInfo{}, err
	}
	return mounts[0], nil
}

// Unmount unmounts a mount on the local node, after what was written through
// it is uploaded (see Options.CacheSyncTimeout).
func Unmount(process gen.Process, name string) error {
	return UnmountOn(process, process.Node().Name(), name)
}

// UnmountOn unmounts a mount on another node.
func UnmountOn(process gen.Process, node gen.Atom, name string) error {
	_, err := call(process, node, requestUnmount{Name: name})
	return err
}

// List returns the local node's mounts.
func List(process gen.Process) ([]MountInfo, error) {
	return ListOn(process, process.Node().Name())
}

// ListOn returns another node's mounts.
func ListOn(process gen.Process, node gen.Atom) ([]MountInfo, error) {
	return call(process, node, requestList{})
}

// Monitor subscribes the process to the local node's mount events: MountUp
// and MountDown arrive in HandleEvent. It returns the current mounts.
func Monitor(process gen.Process) ([]MountInfo, error) {
	if _, err := process.MonitorEvent(Event(process)); err != nil {
		return nil, err
	}
	return List(process)
}

// Event is the mount event of the process's node, for MonitorEvent and
// LinkEvent.
func Event(process gen.Process) gen.Event {
	return gen.Event{Name: EventName, Node: process.Node().Name()}
}

func call(process gen.Process, node gen.Atom, request any) ([]MountInfo, error) {
	r, err := callReply(process, node, request)
	if err != nil {
		return nil, err
	}
	if r.Error != "" {
		return r.Mounts, errors.New(r.Error)
	}
	return r.Mounts, nil
}

func callReply(process gen.Process, node gen.Atom, request any) (reply, error) {
	to := gen.ProcessID{Name: nameMounter, Node: node}
	v, err := process.CallWithTimeout(to, request, int(DefaultCallTimeout.Seconds()))
	if err != nil {
		if errors.Is(err, gen.ErrProcessUnknown) {
			return reply{}, ErrNotRunning
		}
		return reply{}, err
	}
	r, ok := v.(reply)
	if ok == false {
		return reply{}, errors.New("rclone: unexpected reply from the mounter")
	}
	return r, nil
}
