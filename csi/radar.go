package csi

import (
	"cmp"
	"fmt"
	"maps"
	"slices"

	"ergo.services/application/radar"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

// The metrics reported to radar (Options.Radar). radar adds a "node" label.
const (
	metricPluginHealthy = "csi_plugin_healthy"
	metricVolumes       = "csi_volumes"
	metricClaims        = "csi_claims"
	metricMounts        = "csi_mounts"
	metricCalls         = "csi_calls_total"
)

func factoryReporter() gen.ProcessBehavior {
	return &reporter{}
}

type messageReport struct{}

// reporter tells the radar application how the plugins, volumes and mounts
// are: a readiness signal per plugin, gauges, and the plugin calls counted.
// It asks the other actors, rather than following their events, so a
// restarted actor costs it nothing.
type reporter struct {
	act.Actor
	options Options
	hub     *hub
	signals map[string]gen.Atom // by plugin name
}

func (r *reporter) Init(args ...any) error {
	r.options, r.hub = args[0].(Options), args[1].(*hub)
	r.signals = map[string]gen.Atom{}
	if err := radar.RegisterGauge(r, metricPluginHealthy, "1 if the plugin answers its probe, 0 if not", []string{"plugin"}); err != nil {
		return fmt.Errorf("csi: radar: %w", err)
	}
	if err := radar.RegisterGauge(r, metricVolumes, "Volumes in the registry (controller node)", nil); err != nil {
		return fmt.Errorf("csi: radar: %w", err)
	}
	if err := radar.RegisterGauge(r, metricClaims, "Claims on the volumes in the registry (controller node)", nil); err != nil {
		return fmt.Errorf("csi: radar: %w", err)
	}
	if err := radar.RegisterGauge(r, metricMounts, "Volumes mounted on the node, by target", nil); err != nil {
		return fmt.Errorf("csi: radar: %w", err)
	}
	if err := radar.RegisterCounter(r, metricCalls, "Calls to the plugins on the node", []string{"method", "result"}); err != nil {
		return fmt.Errorf("csi: radar: %w", err)
	}
	for _, p := range r.options.Plugins {
		signal := gen.Atom("csi_" + p.Name)
		if err := radar.RegisterService(r, signal, radar.ProbeReadiness, 0); err != nil {
			return fmt.Errorf("csi: radar: register %s: %w", signal, err)
		}
		r.signals[p.Name] = signal
	}
	r.Send(r.PID(), messageReport{})
	return nil
}

func (r *reporter) HandleMessage(from gen.PID, message any) error {
	if _, ok := message.(messageReport); ok == false {
		return nil
	}
	defer r.SendAfter(r.PID(), messageReport{}, r.options.RadarInterval)

	for _, p := range r.hub.list() {
		up := 0.0
		if p.Healthy {
			up = 1
			radar.ServiceUp(r, r.signals[p.Name])
		} else {
			radar.ServiceDown(r, r.signals[p.Name])
		}
		radar.GaugeSet(r, metricPluginHealthy, up, []string{p.Name})
	}
	calls := r.hub.takeCalls()
	for _, k := range slices.SortedFunc(maps.Keys(calls), func(a, b [2]string) int {
		return cmp.Or(cmp.Compare(a[0], b[0]), cmp.Compare(a[1], b[1]))
	}) {
		radar.CounterAdd(r, metricCalls, calls[k], []string{k[0], k[1]})
	}

	local := r.Node().Name()
	if v, err := r.CallWithTimeout(gen.ProcessID{Name: nameNode, Node: local}, requestMounts{}, 10); err == nil {
		out, _ := v.(reply)
		radar.GaugeSet(r, metricMounts, float64(len(out.Mounts)), nil)
	}
	if r.options.Controller != "" && r.options.Controller != local {
		return nil
	}
	v, err := r.CallWithTimeout(gen.ProcessID{Name: nameController, Node: local}, requestVolumes{}, 10)
	if err != nil {
		r.Log().Debug("csi: radar: list the volumes: %s", err)
		return nil
	}
	out, _ := v.(reply)
	claims := 0
	for _, vol := range out.Volumes {
		claims += len(vol.Claims)
	}
	radar.GaugeSet(r, metricVolumes, float64(len(out.Volumes)), nil)
	radar.GaugeSet(r, metricClaims, float64(claims), nil)
	return nil
}
