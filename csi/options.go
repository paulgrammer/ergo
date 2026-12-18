package csi

import (
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"ergo.services/ergo/gen"
)

// Options configures the CSI application.
type Options struct {
	// Plugins are the CSI plugins on this node, reached over their unix
	// sockets. A plugin can run the controller service, the node service,
	// or both.
	Plugins []Plugin

	// Volumes are created, or registered if they have an ExternalID, when
	// the application starts on the controller node. A volume that exists
	// is left as it is, so restarts are safe.
	Volumes []Volume

	// StateDir holds the staging directories (StateDir/staging/<plugin>/
	// <volume>) and, unless Store is set, the volume registry and the mount
	// table. Plugins that stage volumes must see it at the same path.
	// Default: DefaultStateDir.
	StateDir string
	// Store keeps the volume registry and the mount table. Default: a
	// FileStore in StateDir.
	Store Store

	// Controller is the node that keeps the volume registry and talks to
	// the controller plugins. Default (empty): this node.
	Controller gen.Atom

	// ManageFrom are the other nodes allowed to manage volumes on the
	// controller node (Create, Register, Deregister, Delete, Expand and the
	// snapshots) and to mount, unmount and list on this node (MountOn,
	// UnmountOn, ListMountsOn): regular expressions matched against the node
	// name, like "^scheduler@". Default (nil): every node that connected. An
	// empty, non-nil list allows none. Which nodes may claim a volume is up
	// to the volume's Access.
	ManageFrom []string

	// ProbeInterval is how often each plugin is probed. Default:
	// DefaultProbeInterval.
	ProbeInterval time.Duration
	// RetryInterval is how long a plugin that is down, a plugin command
	// that exited, or a background step that failed waits before it is
	// tried again. Default: DefaultRetryInterval.
	RetryInterval time.Duration
	// CallTimeout bounds each call to a plugin. Default: DefaultCallTimeout.
	CallTimeout time.Duration

	// Radar reports the plugins, volumes and mounts to the radar application
	// (ergo.services/application/radar), which must run on the node too: a
	// readiness signal per plugin ("csi_<name>", down while its probe
	// fails), and Prometheus metrics. List radar before csi in the node's
	// Applications. Off by default.
	Radar bool
	// RadarInterval is how often they are reported. Default:
	// DefaultRadarInterval.
	RadarInterval time.Duration
}

// Plugin is a CSI plugin: a program serving the CSI gRPC services on a unix
// socket.
type Plugin struct {
	// Name identifies the plugin on its node. Volumes name it, so a plugin
	// for the same storage has the same Name on every node.
	Name string
	// Endpoint is the plugin's unix socket, e.g. /run/csi/ebs.sock.
	Endpoint string
	// Command starts the plugin: the application runs it, and runs it
	// again if it exits. Leave it empty for a plugin started some other way
	// (a container, systemd).
	Command []string
	// Env is added to the environment of Command, or of the Image's
	// container, as "KEY=value".
	Env []string

	// Image runs the plugin from a container image, as a Kubernetes
	// DaemonSet runs a CSI driver: the application has the cri application
	// (github.com/paulgrammer/ergo/cri), which must run on the node too, run
	// it in the pod "csi-plugin-<Name>", privileged, with the host's network
	// and process namespaces, and kept running. The container sees the
	// socket's directory, StateDir and Paths at the same paths as the host,
	// with mounts propagating both ways, and the host's /dev. The pod is
	// removed when the application stops. Not with Command.
	Image string
	// Args are the arguments of the Image's entrypoint, like
	// "--endpoint=unix:///run/csi/ebs.sock".
	Args []string
	// Paths are the host directories, besides StateDir, that the Image's
	// container shares with the host: the directories mount targets live
	// in, like "/mnt", and any the plugin keeps its state in. A plugin run
	// from an Image mounts only under StateDir and Paths.
	Paths []string
}

// Volume is a volume in a storage system, known by name.
type Volume struct {
	// Name identifies the volume. It is also the name the plugin is asked
	// to create it with, so creating it again is safe.
	Name string
	// Plugin is the name of the plugin that serves the volume.
	Plugin string
	// ExternalID registers a volume that exists already, by its ID in the
	// storage system, instead of creating one.
	ExternalID string
	// CapacityMin and CapacityMax bound the size in bytes of a volume
	// created. 0: no bound.
	CapacityMin int64
	CapacityMax int64
	// Capabilities are how the volume may be used. A mount takes the first
	// that allows it. Default: one single-node-writer file system.
	Capabilities []Capability
	// Parameters are passed to the plugin when it creates the volume.
	Parameters map[string]string
	// Secrets are passed to every plugin call about the volume (create,
	// publish, stage, ...). They are kept in the Store and sent to the
	// nodes that mount the volume.
	Secrets map[string]string
	// Context is passed to the node calls (stage, publish). For a volume
	// created, the context the plugin returns is added to it.
	Context map[string]string
	// Topology is where the volume must be reachable: segments such as
	// {"zone": "a"}. For a volume created, the plugin is asked for one
	// reachable from these, and the volume's own topology is what it
	// returns. For a volume registered, it is the volume's topology.
	Topology []map[string]string
	// FromSnapshot creates the volume from a snapshot, by its ID.
	FromSnapshot string
	// Access decides which nodes may claim (mount) the volume. Default
	// (nil): every node that connected.
	Access *Access
}

// Access lists the nodes that may mount a volume: regular expressions
// matched against the node name, like "^db@" or "@worker-[0-9]+$". The
// controller node always may.
type Access struct {
	// Read may mount the volume read-only.
	Read []string
	// Write may also mount it read-write.
	Write []string
}

var accessModes = map[AccessMode]bool{
	SingleNodeWriter:       true,
	SingleNodeReaderOnly:   true,
	SingleNodeSingleWriter: true,
	SingleNodeMultiWriter:  true,
	MultiNodeReaderOnly:    true,
	MultiNodeSingleWriter:  true,
	MultiNodeMultiWriter:   true,
}

func applyDefaults(o Options) Options {
	if o.StateDir == "" {
		o.StateDir = DefaultStateDir
	}
	if o.ProbeInterval <= 0 {
		o.ProbeInterval = DefaultProbeInterval
	}
	if o.RetryInterval <= 0 {
		o.RetryInterval = DefaultRetryInterval
	}
	if o.CallTimeout <= 0 {
		o.CallTimeout = DefaultCallTimeout
	}
	if o.RadarInterval <= 0 {
		o.RadarInterval = DefaultRadarInterval
	}
	return o
}

func validate(o Options) error {
	if filepath.IsAbs(o.StateDir) == false {
		return fmt.Errorf("csi: StateDir %q is not absolute", o.StateDir)
	}
	if err := validPatterns("ManageFrom", o.ManageFrom); err != nil {
		return err
	}
	plugins := make(map[string]bool)
	for _, p := range o.Plugins {
		if err := validatePlugin(p); err != nil {
			return err
		}
		if plugins[p.Name] {
			return fmt.Errorf("csi: two plugins are named %q", p.Name)
		}
		plugins[p.Name] = true
	}
	if len(o.Volumes) > 0 && o.Controller != "" {
		return errors.New("csi: Volumes are kept by the controller node; this node has Controller set to another")
	}
	volumes := make(map[string]bool)
	for _, v := range o.Volumes {
		if err := validateVolume(v); err != nil {
			return err
		}
		if volumes[v.Name] {
			return fmt.Errorf("csi: two volumes are named %q", v.Name)
		}
		volumes[v.Name] = true
	}
	return nil
}

func validatePlugin(p Plugin) error {
	if validName(p.Name) == false {
		return fmt.Errorf("csi: invalid plugin name %q", p.Name)
	}
	if filepath.IsAbs(p.Endpoint) == false {
		return fmt.Errorf("csi: plugin %q: Endpoint %q is not an absolute socket path", p.Name, p.Endpoint)
	}
	if p.Image == "" {
		if len(p.Args) > 0 || len(p.Paths) > 0 {
			return fmt.Errorf("csi: plugin %q: Args and Paths are for a plugin run from an Image", p.Name)
		}
		return nil
	}
	if len(p.Command) > 0 {
		return fmt.Errorf("csi: plugin %q has both an Image and a Command; it runs from one or the other", p.Name)
	}
	if podName.MatchString(podPrefix+p.Name) == false {
		return fmt.Errorf("csi: plugin %q runs from an Image, in the pod %q: its name needs letters, digits, '-', '_' and '.' only, ending with a letter or a digit, up to %d", p.Name, podPrefix+p.Name, 63-len(podPrefix))
	}
	for _, path := range p.Paths {
		if filepath.IsAbs(path) == false {
			return fmt.Errorf("csi: plugin %q: path %q is not absolute", p.Name, path)
		}
	}
	return nil
}

// podPrefix starts the name of the cri pod a plugin with an Image runs in.
const podPrefix = "csi-plugin-"

// podName is what the cri application accepts as a pod name.
var podName = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9_.-]{0,61}[A-Za-z0-9])?$`)

// hasImage reports whether a plugin runs from an image, which needs the cri
// application.
func hasImage(plugins []Plugin) bool {
	for _, p := range plugins {
		if p.Image != "" {
			return true
		}
	}
	return false
}

func validateVolume(v Volume) error {
	if validName(v.Name) == false {
		return fmt.Errorf("csi: invalid volume name %q", v.Name)
	}
	if v.Plugin == "" {
		return fmt.Errorf("csi: volume %q has no Plugin", v.Name)
	}
	if v.CapacityMin < 0 || v.CapacityMax < 0 || (v.CapacityMax > 0 && v.CapacityMin > v.CapacityMax) {
		return fmt.Errorf("csi: volume %q: invalid capacity range %d-%d", v.Name, v.CapacityMin, v.CapacityMax)
	}
	for _, c := range v.Capabilities {
		if accessModes[c.AccessMode] == false {
			return fmt.Errorf("csi: volume %q: unknown access mode %q", v.Name, c.AccessMode)
		}
		if c.Block && (c.FSType != "" || len(c.MountFlags) > 0) {
			return fmt.Errorf("csi: volume %q: a block capability has no FSType or MountFlags", v.Name)
		}
	}
	if a := v.Access; a != nil {
		if err := validPatterns("Access.Read", a.Read); err != nil {
			return fmt.Errorf("csi: volume %q: %w", v.Name, err)
		}
		if err := validPatterns("Access.Write", a.Write); err != nil {
			return fmt.Errorf("csi: volume %q: %w", v.Name, err)
		}
	}
	return nil
}

// validName accepts names that are safe as a path element and in a process
// name.
func validName(name string) bool {
	return name != "" && name != "." && name != ".." && strings.ContainsAny(name, "/\\ \x00") == false
}

func validPatterns(field string, patterns []string) error {
	for _, p := range patterns {
		if _, err := regexp.Compile(p); err != nil {
			return fmt.Errorf("csi: %s: %w", field, err)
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

// mayClaim reports whether node may mount a volume with access a.
func mayClaim(a *Access, node gen.Atom, readOnly bool) bool {
	if a == nil {
		return true
	}
	if readOnly == false {
		return matchesAny(a.Write, node)
	}
	return matchesAny(a.Read, node) || matchesAny(a.Write, node)
}

func matchesAny(patterns []string, node gen.Atom) bool {
	return patterns != nil && allowed(patterns, node)
}

// withDefaults fills in what a volume leaves out.
func (v Volume) withDefaults() Volume {
	if len(v.Capabilities) == 0 {
		v.Capabilities = []Capability{{AccessMode: SingleNodeWriter}}
	}
	return v
}
