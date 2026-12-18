package csi

// requestCreate asks the controller to create a volume, or to register it if
// it has an ExternalID.
type requestCreate struct {
	Volume Volume
}

// requestDeregister asks the controller to forget a volume, leaving it in
// the storage system.
type requestDeregister struct {
	Name string
}

// requestDelete asks the controller to delete a volume from the storage
// system.
type requestDelete struct {
	Name string
}

// requestExpand asks the controller to grow a volume.
type requestExpand struct {
	Name        string
	CapacityMin int64
	CapacityMax int64
}

// requestVolumes asks the controller for its volumes.
type requestVolumes struct {
	// All is unused today; EDF does not encode a struct without fields.
	All bool
}

// requestCreateSnapshot asks the controller to snapshot a volume.
type requestCreateSnapshot struct {
	Volume     string
	Name       string
	Parameters map[string]string
}

// requestDeleteSnapshot asks the controller to delete a snapshot.
type requestDeleteSnapshot struct {
	Plugin  string
	ID      string
	Secrets map[string]string
}

// requestSnapshots asks the controller for a plugin's snapshots, of one
// volume if Volume is set.
type requestSnapshots struct {
	Plugin string
	Volume string
}

// nodePlugin is a node plugin as a node claiming a volume describes it.
type nodePlugin struct {
	Plugin   string
	NodeID   string
	Topology map[string]string
}

// requestClaim is a node asking the controller for a volume, to mount it at
// Target. Plugins are the node's healthy node plugins; the controller picks
// the volume's.
type requestClaim struct {
	Volume   string
	Target   string
	ReadOnly bool
	Plugins  []nodePlugin
}

// requestRelease is a node giving a claim back.
type requestRelease struct {
	Volume string
	Target string
}

// requestMount asks a node to mount a volume.
type requestMount struct {
	Volume   string
	Target   string
	ReadOnly bool
}

// requestUnmount asks a node to unmount a volume from a target.
type requestUnmount struct {
	Volume string
	Target string
}

// requestMounts asks a node for its mounts.
type requestMounts struct {
	All bool
}

// requestPlugins asks a node for its plugins.
type requestPlugins struct {
	All bool
}

// grant is what a node gets for a claim: what it needs to stage and publish
// the volume.
type grant struct {
	Volume         VolumeInfo
	Secrets        map[string]string
	Capability     Capability
	PublishContext map[string]string
}

// reply is the actors' answer. Error carries a failure across the wire.
type reply struct {
	Volumes   []VolumeInfo
	Snapshots []SnapshotInfo
	Mounts    []MountInfo
	Plugins   []PluginInfo
	Grant     grant
	Error     string
}

// messageDone hands an actor the result of work it ran in a goroutine; id
// finds what to do with it.
type messageDone struct {
	id     uint64
	result any
}

// networkTypes are the types that cross the wire and must be registered with
// EDF on every node running the application. A struct comes after the types
// it holds.
func networkTypes() []any {
	return []any{
		AccessMode(""),
		MountState(""),
		Capability{},
		Access{},
		Claim{},
		Volume{},
		VolumeInfo{},
		SnapshotInfo{},
		MountInfo{},
		PluginInfo{},
		VolumeMounted{},
		VolumeUnmounted{},
		PluginUp{},
		PluginDown{},
		requestCreate{},
		requestDeregister{},
		requestDelete{},
		requestExpand{},
		requestVolumes{},
		requestCreateSnapshot{},
		requestDeleteSnapshot{},
		requestSnapshots{},
		nodePlugin{},
		requestClaim{},
		requestRelease{},
		requestMount{},
		requestUnmount{},
		requestMounts{},
		requestPlugins{},
		grant{},
		reply{},
	}
}
