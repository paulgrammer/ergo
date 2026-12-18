package csi

import (
	"time"

	"ergo.services/ergo/gen"
)

const (
	// Name is the application name.
	Name gen.Atom = "csi"

	// EventName is the node event VolumeMounted, VolumeUnmounted, PluginUp and
	// PluginDown are published to. Subscribe with Monitor.
	EventName gen.Atom = "csi"

	// DefaultStateDir holds the staging directories and, unless
	// Options.Store is set, the volume registry and the mount table.
	DefaultStateDir = "/var/lib/ergo-csi"

	// DefaultProbeInterval is how often a plugin is probed.
	DefaultProbeInterval = 10 * time.Second
	// DefaultRetryInterval is how long a plugin that is down, a plugin
	// command that exited, or a step that failed in the background waits
	// before it is tried again.
	DefaultRetryInterval = 5 * time.Second
	// DefaultCallTimeout bounds each call to a plugin.
	DefaultCallTimeout = time.Minute

	// DefaultRadarInterval is how often the plugins, volumes and mounts are
	// reported to radar (Options.Radar).
	DefaultRadarInterval = 2 * time.Second

	// waitTimeout is how long the public functions wait for the actors. A
	// mount makes several plugin calls, on two nodes.
	waitTimeout = 5 * time.Minute

	nameSup        gen.Atom = "csi_sup"
	nameController gen.Atom = "csi_controller"
	nameNode       gen.Atom = "csi_node"
	nameRadar      gen.Atom = "csi_radar"
	prefixPlugin            = "csi_plugin_"
)

func pluginProcess(name string) gen.Atom {
	return gen.Atom(prefixPlugin + name)
}
