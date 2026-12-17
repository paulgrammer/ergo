package tailscale

import (
	"fmt"
	"strconv"

	"ergo.services/application/radar"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

// The signal and metrics reported to radar (Options.Radar). radar adds a
// "node" label to every metric.
const signalNode gen.Atom = "tailscale_node"

const (
	metricUp                = "tailscale_up"
	metricPeers             = "tailscale_peers"
	metricNodes             = "tailscale_nodes"
	metricRouted            = "tailscale_routed_nodes"
	metricRestarts          = "tailscale_restarts_total"
	metricStartFailures     = "tailscale_start_failures_total"
	metricDiscoveryFailures = "tailscale_discovery_failures_total"

	// radarCallTimeout (seconds) is short: a call that reaches an actor as it
	// dies is only answered by the timeout, and the reporter waits.
	radarCallTimeout = 1
)

func factoryReporter() gen.ProcessBehavior {
	return &reporter{}
}

type messageReport struct{}

// reporter tells the radar application how Tailscale is on this node: the
// readiness signal "tailscale_node", up while Tailscale is, and metrics for
// the node actor and the router. It asks them by name for what they report
// to Inspect, and monitors the node actor by name to count its restarts.
type reporter struct {
	act.Actor
	options Options
	// totals already counted, by metric: Inspect reports running totals,
	// Prometheus counters take increments.
	totals     map[string]float64
	monitoring bool
}

func (r *reporter) Init(args ...any) error {
	r.options = args[0].(Options)
	r.totals = map[string]float64{}

	gauges := []struct{ name, help string }{
		{metricUp, "1 if Tailscale is up"},
		{metricNodes, "Ergo nodes found on the tailnet"},
		{metricRouted, "Ergo nodes routed over the tailnet"},
	}
	for _, g := range gauges {
		if err := radar.RegisterGauge(r, g.name, g.help, nil); err != nil {
			return fmt.Errorf("tailscale: radar: %w", err)
		}
	}
	if err := radar.RegisterGauge(r, metricPeers, "Tailnet peers, by whether traffic is relayed through DERP", []string{"relayed"}); err != nil {
		return fmt.Errorf("tailscale: radar: %w", err)
	}
	counters := []struct{ name, help string }{
		{metricRestarts, "Times the data plane went away and was started again"},
		{metricStartFailures, "Failed attempts to bring Tailscale up"},
		{metricDiscoveryFailures, "Peers that could not be asked which Ergo node they run"},
	}
	for _, c := range counters {
		if err := radar.RegisterCounter(r, c.name, c.help, nil); err != nil {
			return fmt.Errorf("tailscale: radar: %w", err)
		}
	}
	if err := radar.RegisterService(r, signalNode, radar.ProbeReadiness, 0); err != nil {
		return fmt.Errorf("tailscale: radar: %w", err)
	}
	radar.ServiceDown(r, signalNode) // until the node actor says otherwise
	r.Send(r.PID(), messageReport{})
	return nil
}

func (r *reporter) HandleMessage(from gen.PID, message any) error {
	if down, ok := message.(gen.MessageDownProcessID); ok {
		if down.ProcessID.Name == nameNode {
			r.monitoring = false
			radar.CounterAdd(r, metricRestarts, 1, nil)
			delete(r.totals, metricStartFailures) // the new one counts from zero
		}
		if down.ProcessID.Name == nameRouter {
			delete(r.totals, metricDiscoveryFailures)
		}
		return nil
	}
	if _, ok := message.(messageReport); ok == false {
		return nil
	}
	defer r.SendAfter(r.PID(), messageReport{}, r.options.RadarInterval)
	r.reportNode()
	r.reportRouter()
	return nil
}

func (r *reporter) reportNode() {
	if r.monitoring == false {
		// Not there between a restart and its new start: try next time.
		err := r.MonitorProcessID(gen.ProcessID{Name: nameNode, Node: r.Node().Name()})
		r.monitoring = err == nil
	}
	info, ok := r.inspect(nameNode)
	if ok {
		r.total(metricStartFailures, info["start_failures"])
	}
	if ok == false || info["state"] != StateUp.String() {
		radar.ServiceDown(r, signalNode)
		radar.GaugeSet(r, metricUp, 0, nil)
		return
	}
	radar.ServiceUp(r, signalNode)
	radar.GaugeSet(r, metricUp, 1, nil)
}

func (r *reporter) reportRouter() {
	if info, ok := r.inspect(nameRouter); ok {
		r.total(metricDiscoveryFailures, info["discovery_failures"])
		r.gauge(metricRouted, info["routed"])
	}
	self := gen.ProcessID{Name: nameRouter, Node: r.Node().Name()}
	v, err := r.CallWithTimeout(self, requestPeers{}, radarCallTimeout)
	peers, ok := v.([]Peer)
	if err != nil || ok == false {
		return
	}
	var direct, relayed, nodes float64
	for _, p := range peers {
		if p.Relayed {
			relayed++
		} else {
			direct++
		}
		if p.Node != "" {
			nodes++
		}
	}
	radar.GaugeSet(r, metricPeers, direct, []string{"false"})
	radar.GaugeSet(r, metricPeers, relayed, []string{"true"})
	radar.GaugeSet(r, metricNodes, nodes, nil)
}

func (r *reporter) inspect(name gen.Atom) (map[string]string, bool) {
	v, err := r.CallWithTimeout(gen.ProcessID{Name: name, Node: r.Node().Name()}, requestInspect{}, radarCallTimeout)
	if err != nil {
		r.Log().Debug("tailscale: radar: inspect %s: %s", name, err)
		return nil, false
	}
	info, ok := v.(map[string]string)
	return info, ok
}

func (r *reporter) gauge(name, value string) {
	if v, err := strconv.ParseFloat(value, 64); err == nil {
		radar.GaugeSet(r, name, v, nil)
	}
}

// total counts what a running total grew by since the last report. A total
// that went down (its actor restarted) starts over from it.
func (r *reporter) total(name, value string) {
	v, err := strconv.ParseFloat(value, 64)
	if err != nil {
		return
	}
	last, seen := r.totals[name]
	r.totals[name] = v
	switch {
	case seen == false || v < last:
		if v > 0 {
			radar.CounterAdd(r, name, v, nil)
		}
	case v > last:
		radar.CounterAdd(r, name, v-last, nil)
	}
}
