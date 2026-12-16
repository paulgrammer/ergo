package dns

import (
	"slices"
	"strings"

	"ergo.services/application/radar"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

// zone runs the server, follows the overlay's addresses, and checks the
// services' instances.
type zone struct {
	act.Actor
	options  Options
	dir      *directory
	srv      *server
	busy     bool
	watching bool
	serving  map[string][]gen.Atom // the instances served last, for logs
	failing  map[string]int        // instances failing their check, for radar
	ready    bool                  // the radar signal is up

	overlayKnown bool // the overlay's addresses came
}

type messageRefresh struct{}
type messageReport struct{}
type messageWatch struct{}
type messageChecked struct {
	healthy map[string][]instance
	why     map[string]map[gen.Atom]string
}

func factoryZone() gen.ProcessBehavior {
	return &zone{}
}

func (z *zone) Init(args ...any) error {
	z.options = args[0].(Options)
	z.dir = newDirectory(z.Node(), z.options)
	srv, err := listen(z.dir)
	if err != nil {
		return err
	}
	z.srv = srv
	z.serving = map[string][]gen.Atom{}
	z.failing = map[string]int{}
	if z.options.Radar {
		if err := registerMetrics(z); err != nil {
			srv.shutdown()
			return err
		}
		z.setReady()
		z.Send(z.PID(), messageReport{})
	}
	z.Log().Info("dns: answering for %s on %s", z.options.Zone, srv.addr())
	z.Send(z.PID(), messageRefresh{})
	if z.options.Overlay != nil {
		z.Send(z.PID(), messageWatch{})
	}
	return nil
}

func (z *zone) HandleMessage(from gen.PID, message any) error {
	switch m := message.(type) {
	case messageRefresh:
		z.SendAfter(z.PID(), messageRefresh{}, z.options.RefreshInterval)
		if z.busy || len(z.options.Services) == 0 {
			return nil
		}
		z.busy = true
		dir, node, pid := z.dir, z.Node(), z.PID()
		go func() {
			healthy, why := dir.check()
			node.Send(pid, messageChecked{healthy: healthy, why: why})
		}()

	case messageChecked:
		z.busy = false
		z.dir.services.Store(&m.healthy)
		z.logChanges(m)
		for name := range m.why {
			z.failing[name] = len(m.why[name])
		}

	case messageReport:
		z.report()

	case messageWatch:
		z.watch()

	case gen.MessageDownEvent:
		// The overlay's publisher went away: keep its last addresses, and
		// watch for it again.
		z.watching = false
		z.SendAfter(z.PID(), messageWatch{}, z.options.RefreshInterval)
	}
	return nil
}

// watch subscribes to the overlay's event, again until it works.
func (z *zone) watch() {
	if z.watching {
		return
	}
	events, err := z.MonitorEvent(z.options.Overlay.Event)
	if err != nil {
		z.Log().Warning("dns: overlay event %s: %s (retrying)", z.options.Overlay.Event, err)
		z.SendAfter(z.PID(), messageWatch{}, z.options.RefreshInterval)
		return
	}
	z.watching = true
	for _, e := range events {
		z.overlay(e.Message)
	}
}

func (z *zone) overlay(message any) {
	if addrs := z.options.Overlay.Addrs(message); addrs != nil {
		z.dir.setOverlay(addrs)
		z.overlayKnown = true
		z.setReady()
	}
}

// setReady raises the radar signal once the zone can answer: at once, or
// with an overlay, once its addresses came.
func (z *zone) setReady() {
	if z.options.Radar == false || z.ready {
		return
	}
	if z.options.Overlay != nil && z.overlayKnown == false {
		radar.ServiceDown(z, signalReady)
		return
	}
	z.ready = true
	radar.ServiceUp(z, signalReady)
}

func (z *zone) report() {
	z.SendAfter(z.PID(), messageReport{}, z.options.RadarInterval)
	for k, n := range z.srv.counts.growth() {
		radar.CounterAdd(z, metricQueries, float64(n), []string{k[0], k[1]})
	}
	for name := range z.options.Services {
		radar.GaugeSet(z, metricInstances, float64(len(z.serving[name])), []string{name, "serving"})
		radar.GaugeSet(z, metricInstances, float64(z.failing[name]), []string{name, "failing"})
	}
	if z.options.Overlay != nil {
		radar.GaugeSet(z, metricOverlay, float64(len(*z.dir.overlay.Load())), nil)
	}
}

func (z *zone) HandleEvent(message gen.MessageEvent) error {
	if z.options.Overlay != nil && message.Event == z.options.Overlay.Event {
		z.overlay(message.Message)
	}
	return nil
}

func (z *zone) logChanges(m messageChecked) {
	for name, instances := range m.healthy {
		var now []gen.Atom
		for _, in := range instances {
			now = append(now, in.node)
		}
		before := z.serving[name]
		for _, node := range now {
			if slices.Contains(before, node) == false {
				z.Log().Info("dns: %s: serving %s", name, node)
			}
		}
		for _, node := range before {
			if slices.Contains(now, node) == false {
				reason := m.why[name][node]
				if reason == "" {
					reason = "not running the application, or out of rotation"
				}
				z.Log().Warning("dns: %s: no longer serving %s: %s", name, node, strings.TrimSpace(reason))
			}
		}
		z.serving[name] = now
	}
}

func (z *zone) HandleInspect(from gen.PID, item ...string) map[string]string {
	info := map[string]string{"zone": z.options.Zone, "listen": z.srv.addr()}
	for name, nodes := range z.serving {
		var names []string
		for _, n := range nodes {
			names = append(names, string(n))
		}
		info["service."+name] = strings.Join(names, ",")
	}
	return info
}

func (z *zone) Terminate(reason error) {
	if z.srv != nil {
		z.srv.shutdown()
	}
}
