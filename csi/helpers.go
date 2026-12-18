package csi

import (
	"errors"
	"sync"

	"ergo.services/ergo/gen"
)

var (
	// ErrNotRunning is returned when the CSI application doesn't run on the
	// node asked, or the node asked isn't a controller node.
	ErrNotRunning = errors.New("csi: the application is not running")

	errNoOptions = errors.New("csi: missing options in the application env")
)

// controllers maps each node running the application to its controller
// node (Options.Controller), for the functions below.
var controllers sync.Map

func setController(node, controller gen.Atom) { controllers.Store(node, controller) }
func clearController(node gen.Atom)           { controllers.Delete(node) }

// Controller returns the controller node of the application on the
// process's node: where Create, List and the other volume functions go.
func Controller(process gen.Process) gen.Atom {
	if v, ok := controllers.Load(process.Node().Name()); ok {
		return v.(gen.Atom)
	}
	return process.Node().Name()
}

// Create creates a volume through the controller plugin, or registers it if
// it has an ExternalID. A volume of the same name and plugin that exists is
// returned as it is, so asking again is safe.
func Create(process gen.Process, v Volume) (VolumeInfo, error) {
	return volume(process, requestCreate{Volume: v})
}

// Register adds a volume that exists in the storage system, by its
// ExternalID, without asking the plugin to create it.
func Register(process gen.Process, v Volume) (VolumeInfo, error) {
	if v.ExternalID == "" {
		return VolumeInfo{}, errors.New("csi: Register needs the volume's ExternalID")
	}
	return volume(process, requestCreate{Volume: v})
}

// Deregister forgets a volume, leaving it in the storage system. It is
// refused while the volume is mounted.
func Deregister(process gen.Process, name string) error {
	_, err := call(process, Controller(process), nameController, requestDeregister{Name: name})
	return err
}

// Delete deletes a volume from the storage system and forgets it. It is
// refused while the volume is mounted.
func Delete(process gen.Process, name string) error {
	_, err := call(process, Controller(process), nameController, requestDelete{Name: name})
	return err
}

// Expand grows a volume to at least minBytes, and at most maxBytes (0: no
// bound), through the controller plugin. A file system on it grows when the
// plugin does that on its own; node expansion is not done.
func Expand(process gen.Process, name string, minBytes, maxBytes int64) (VolumeInfo, error) {
	return volume(process, requestExpand{Name: name, CapacityMin: minBytes, CapacityMax: maxBytes})
}

// List returns the volumes in the registry, with their claims.
func List(process gen.Process) ([]VolumeInfo, error) {
	r, err := call(process, Controller(process), nameController, requestVolumes{})
	return r.Volumes, err
}

// CreateSnapshot snapshots a volume, naming the snapshot name; taking the
// same snapshot again is safe. parameters go to the plugin.
func CreateSnapshot(process gen.Process, volume, name string, parameters map[string]string) (SnapshotInfo, error) {
	r, err := call(process, Controller(process), nameController, requestCreateSnapshot{Volume: volume, Name: name, Parameters: parameters})
	if err != nil {
		return SnapshotInfo{}, err
	}
	return r.Snapshots[0], nil
}

// DeleteSnapshot deletes a snapshot by its ID, with the plugin that made
// it. secrets go to the plugin.
func DeleteSnapshot(process gen.Process, plugin, id string, secrets map[string]string) error {
	_, err := call(process, Controller(process), nameController, requestDeleteSnapshot{Plugin: plugin, ID: id, Secrets: secrets})
	return err
}

// ListSnapshots returns the snapshots a plugin has, of volume only if it
// isn't empty.
func ListSnapshots(process gen.Process, plugin, volume string) ([]SnapshotInfo, error) {
	r, err := call(process, Controller(process), nameController, requestSnapshots{Plugin: plugin, Volume: volume})
	return r.Snapshots, err
}

// Mount mounts a volume at target on the local node: it claims the volume
// from the controller node, then stages and publishes it with the node
// plugin. target is created by the plugin; its parent directory is created
// if missing. Mounting it again at the same target is safe.
func Mount(process gen.Process, volume, target string, readOnly bool) (MountInfo, error) {
	return MountOn(process, process.Node().Name(), volume, target, readOnly)
}

// MountOn mounts a volume at target on another node running the
// application.
func MountOn(process gen.Process, node gen.Atom, volume, target string, readOnly bool) (MountInfo, error) {
	r, err := call(process, node, nameNode, requestMount{Volume: volume, Target: target, ReadOnly: readOnly})
	if err != nil {
		return MountInfo{}, err
	}
	return r.Mounts[0], nil
}

// Unmount unmounts a volume from target on the local node: it unpublishes
// it, unstages it if no other target has it, and gives the claim back.
func Unmount(process gen.Process, volume, target string) error {
	return UnmountOn(process, process.Node().Name(), volume, target)
}

// UnmountOn unmounts a volume from target on another node.
func UnmountOn(process gen.Process, node gen.Atom, volume, target string) error {
	_, err := call(process, node, nameNode, requestUnmount{Volume: volume, Target: target})
	return err
}

// ListMounts returns the local node's mounts.
func ListMounts(process gen.Process) ([]MountInfo, error) {
	return ListMountsOn(process, process.Node().Name())
}

// ListMountsOn returns another node's mounts.
func ListMountsOn(process gen.Process, node gen.Atom) ([]MountInfo, error) {
	r, err := call(process, node, nameNode, requestMounts{})
	return r.Mounts, err
}

// Plugins returns the local node's plugins: what they are, what they can do
// and whether they answer.
func Plugins(process gen.Process) ([]PluginInfo, error) {
	return PluginsOn(process, process.Node().Name())
}

// PluginsOn returns another node's plugins.
func PluginsOn(process gen.Process, node gen.Atom) ([]PluginInfo, error) {
	r, err := call(process, node, nameNode, requestPlugins{})
	return r.Plugins, err
}

// Monitor subscribes the process to the local node's events: VolumeMounted,
// VolumeUnmounted, PluginUp and PluginDown arrive in HandleEvent. It returns
// the current mounts.
func Monitor(process gen.Process) ([]MountInfo, error) {
	if _, err := process.MonitorEvent(Event(process)); err != nil {
		return nil, err
	}
	return ListMounts(process)
}

// Event is the CSI event of the process's node, for MonitorEvent and
// LinkEvent.
func Event(process gen.Process) gen.Event {
	return gen.Event{Name: EventName, Node: process.Node().Name()}
}

func volume(process gen.Process, request any) (VolumeInfo, error) {
	r, err := call(process, Controller(process), nameController, request)
	if err != nil {
		return VolumeInfo{}, err
	}
	return r.Volumes[0], nil
}

func call(process gen.Process, node, name gen.Atom, request any) (reply, error) {
	to := gen.ProcessID{Name: name, Node: node}
	v, err := process.CallWithTimeout(to, request, int(waitTimeout.Seconds()))
	if err != nil {
		if errors.Is(err, gen.ErrProcessUnknown) {
			return reply{}, ErrNotRunning
		}
		return reply{}, err
	}
	r, ok := v.(reply)
	if ok == false {
		return reply{}, errors.New("csi: unexpected reply")
	}
	if r.Error != "" {
		return r, errors.New(r.Error)
	}
	return r, nil
}
