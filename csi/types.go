package csi

import (
	"slices"
	"time"

	"ergo.services/ergo/gen"
)

// AccessMode is how a volume may be used by nodes at once, as CSI defines
// it.
type AccessMode string

const (
	// SingleNodeWriter: read-write on one node at a time.
	SingleNodeWriter AccessMode = "single-node-writer"
	// SingleNodeReaderOnly: read-only on one node at a time.
	SingleNodeReaderOnly AccessMode = "single-node-reader-only"
	// SingleNodeSingleWriter: one node at a time, with one writer on it.
	SingleNodeSingleWriter AccessMode = "single-node-single-writer"
	// SingleNodeMultiWriter: one node at a time, with any number of writers
	// on it.
	SingleNodeMultiWriter AccessMode = "single-node-multi-writer"
	// MultiNodeReaderOnly: read-only on any number of nodes.
	MultiNodeReaderOnly AccessMode = "multi-node-reader-only"
	// MultiNodeSingleWriter: on any number of nodes, with one writer among
	// them.
	MultiNodeSingleWriter AccessMode = "multi-node-single-writer"
	// MultiNodeMultiWriter: read-write on any number of nodes.
	MultiNodeMultiWriter AccessMode = "multi-node-multi-writer"
)

// Capability is a way a volume can be used: an access mode, and either a
// block device or a file system.
type Capability struct {
	AccessMode AccessMode
	// Block attaches the volume as a raw block device. The mount target is
	// then a file.
	Block bool
	// FSType is the file system to mount the volume with (Block false), e.g.
	// "ext4". Default: the plugin's choice.
	FSType string
	// MountFlags are extra mount options (Block false).
	MountFlags []string
}

// VolumeInfo describes a volume in the registry. It holds no secrets.
type VolumeInfo struct {
	Name   string
	Plugin string
	// ID is the volume's ID in the storage system, as the plugin returned it
	// or as given in Volume.ExternalID.
	ID string
	// Capacity is the size in bytes; 0 if the plugin didn't say.
	Capacity     int64
	Capabilities []Capability
	Parameters   map[string]string
	// Context is the volume context passed to the plugin's node calls: what
	// the plugin returned on create, plus Volume.Context.
	Context map[string]string
	// Topology is where the volume is reachable: segments such as
	// {"zone": "a"}. Empty means everywhere.
	Topology []map[string]string
	Access   *Access
	// Registered marks a volume that was registered (Volume.ExternalID)
	// rather than created.
	Registered bool
	// Claims are the targets the volume is mounted at, on any node.
	Claims  []Claim
	Created time.Time
}

// Claim is a node's hold on a volume, for one mount target.
type Claim struct {
	Node gen.Atom
	// NodeID is the node's ID for the plugin (NodeGetInfo).
	NodeID   string
	Target   string
	ReadOnly bool
	// PublishContext is what ControllerPublishVolume returned for the node.
	PublishContext map[string]string
	Since          time.Time
}

// SnapshotInfo describes a snapshot of a volume.
type SnapshotInfo struct {
	ID       string
	Plugin   string
	SourceID string
	Size     int64
	Created  time.Time
	Ready    bool
}

// MountState is the state of a mount on a node.
type MountState string

const (
	// MountPending: being mounted; the volume may be claimed already.
	MountPending MountState = "pending"
	// MountReady: the volume is published at the target.
	MountReady MountState = "mounted"
	// MountReleasing: unmounted on the node, but the claim is not released
	// on the controller node yet; tried again every RetryInterval.
	MountReleasing MountState = "releasing"
)

// MountInfo describes a volume mounted at a target on a node.
type MountInfo struct {
	Volume string
	Plugin string
	// ID is the volume's ID in the storage system.
	ID       string
	Target   string
	ReadOnly bool
	// Staging is where the volume is staged on the node; empty if the
	// plugin doesn't stage.
	Staging    string
	Capability Capability
	State      MountState
	Since      time.Time
	Error      string
}

// PluginInfo describes a plugin on a node, and its health.
type PluginInfo struct {
	// Name is the plugin's name in Options.Plugins.
	Name     string
	Endpoint string
	// Driver and VendorVersion are what the plugin calls itself
	// (GetPluginInfo).
	Driver        string
	VendorVersion string
	// Healthy is set while the plugin answers its probe.
	Healthy bool
	Error   string
	// Since is when Healthy last changed.
	Since time.Time
	// Controller is set if the plugin runs the controller service; its
	// capabilities are named as in CSI, like "CREATE_DELETE_VOLUME".
	Controller             bool
	ControllerCapabilities []string
	// Node is set if the plugin runs the node service.
	Node             bool
	NodeCapabilities []string
	// NodeID, MaxVolumes and Topology are from NodeGetInfo.
	NodeID     string
	MaxVolumes int64
	Topology   map[string]string
}

// VolumeMounted is published to EventName when a volume is mounted at a
// target on the node.
type VolumeMounted struct {
	Info MountInfo
}

// VolumeUnmounted is published to EventName when a volume is unmounted from
// a target on the node.
type VolumeUnmounted struct {
	Info MountInfo
}

// PluginUp is published to EventName when a plugin starts answering.
type PluginUp struct {
	Info PluginInfo
}

// PluginDown is published to EventName when a plugin stops answering.
type PluginDown struct {
	Info PluginInfo
}

func (p PluginInfo) hasController(capability string) bool {
	return p.Healthy && p.Controller && slices.Contains(p.ControllerCapabilities, capability)
}

func (p PluginInfo) hasNode(capability string) bool {
	return p.Node && slices.Contains(p.NodeCapabilities, capability)
}
