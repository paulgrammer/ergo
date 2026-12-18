package csi

import (
	"maps"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Capability names, as CSI's enums name them.
var (
	capCreateDelete    = csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME.String()
	capPublish         = csi.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME.String()
	capSnapshot        = csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT.String()
	capListSnapshots   = csi.ControllerServiceCapability_RPC_LIST_SNAPSHOTS.String()
	capExpand          = csi.ControllerServiceCapability_RPC_EXPAND_VOLUME.String()
	capPublishReadOnly = csi.ControllerServiceCapability_RPC_PUBLISH_READONLY.String()
	capStage           = csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME.String()
)

var specModes = map[AccessMode]csi.VolumeCapability_AccessMode_Mode{
	SingleNodeWriter:       csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
	SingleNodeReaderOnly:   csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY,
	SingleNodeSingleWriter: csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER,
	SingleNodeMultiWriter:  csi.VolumeCapability_AccessMode_SINGLE_NODE_MULTI_WRITER,
	MultiNodeReaderOnly:    csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY,
	MultiNodeSingleWriter:  csi.VolumeCapability_AccessMode_MULTI_NODE_SINGLE_WRITER,
	MultiNodeMultiWriter:   csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER,
}

func specCapability(c Capability) *csi.VolumeCapability {
	out := &csi.VolumeCapability{AccessMode: &csi.VolumeCapability_AccessMode{Mode: specModes[c.AccessMode]}}
	if c.Block {
		out.AccessType = &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}}
		return out
	}
	out.AccessType = &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{
		FsType:     c.FSType,
		MountFlags: c.MountFlags,
	}}
	return out
}

func specCapabilities(list []Capability) []*csi.VolumeCapability {
	out := make([]*csi.VolumeCapability, 0, len(list))
	for _, c := range list {
		out = append(out, specCapability(c))
	}
	return out
}

func specTopology(list []map[string]string) []*csi.Topology {
	var out []*csi.Topology
	for _, t := range list {
		out = append(out, &csi.Topology{Segments: maps.Clone(t)})
	}
	return out
}

func fromTopology(list []*csi.Topology) []map[string]string {
	var out []map[string]string
	for _, t := range list {
		if len(t.GetSegments()) > 0 {
			out = append(out, maps.Clone(t.GetSegments()))
		}
	}
	return out
}

func fromSnapshot(plugin string, s *csi.Snapshot) SnapshotInfo {
	info := SnapshotInfo{
		ID:       s.GetSnapshotId(),
		Plugin:   plugin,
		SourceID: s.GetSourceVolumeId(),
		Size:     s.GetSizeBytes(),
		Ready:    s.GetReadyToUse(),
	}
	if t := s.GetCreationTime(); t != nil {
		info.Created = t.AsTime().In(time.Local)
	}
	return info
}

// reachable reports whether a node with topology node can reach a volume
// with topology volume: some segment of the volume's must be part of the
// node's. A volume with no topology is reachable everywhere.
func reachable(volume []map[string]string, node map[string]string) bool {
	if len(volume) == 0 {
		return true
	}
	for _, segment := range volume {
		ok := true
		for k, v := range segment {
			if node[k] != v {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
	}
	return false
}

// unimplemented reports whether a plugin doesn't serve the method called.
func unimplemented(err error) bool {
	return status.Code(err) == codes.Unimplemented
}

// notFound reports whether the plugin doesn't know the volume or snapshot,
// which is what a repeated delete or unpublish gets.
func notFound(err error) bool {
	return status.Code(err) == codes.NotFound
}

func mergeMaps(a, b map[string]string) map[string]string {
	if len(a) == 0 && len(b) == 0 {
		return nil
	}
	out := maps.Clone(a)
	if out == nil {
		out = map[string]string{}
	}
	maps.Copy(out, b)
	return out
}
