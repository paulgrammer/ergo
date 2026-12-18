package cni

import (
	"fmt"

	"ergo.services/application/radar"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

// The metrics reported to radar (Options.Radar). radar adds a "node" label.
const (
	metricLeases      = "cni_leases"
	metricFreeSubnets = "cni_free_subnets"
	metricConflicts   = "cni_lease_conflicts_total"
)

// signalNetwork is the readiness signal of the pod network.
const signalNetwork gen.Atom = "cni_network"

func factoryReporter() gen.ProcessBehavior {
	return &reporter{}
}

type messageReport struct{}

// reporter tells the radar application how the network is: a readiness
// signal, up while the network is ready, the leases in the group and the
// subnets left, and the races for a subnet this node lost. It asks the
// lease actor every RadarInterval.
type reporter struct {
	act.Actor
	options   Options
	conflicts uint64
}

func (r *reporter) Init(args ...any) error {
	r.options = args[0].(Options)
	if err := radar.RegisterGauge(r, metricLeases, "Nodes holding a pod subnet, in the raft group", nil); err != nil {
		return fmt.Errorf("cni: radar: %w", err)
	}
	if err := radar.RegisterGauge(r, metricFreeSubnets, "Pod subnets of ClusterCIDR no node holds", nil); err != nil {
		return fmt.Errorf("cni: radar: %w", err)
	}
	if err := radar.RegisterCounter(r, metricConflicts, "Subnets another node claimed first, as this node claimed its own", nil); err != nil {
		return fmt.Errorf("cni: radar: %w", err)
	}
	if err := radar.RegisterService(r, signalNetwork, radar.ProbeReadiness, 0); err != nil {
		return fmt.Errorf("cni: radar: register %s: %w", signalNetwork, err)
	}
	// A signal registers up; the network isn't, until the first report says so.
	if err := radar.ServiceDown(r, signalNetwork); err != nil {
		return fmt.Errorf("cni: radar: %s down: %w", signalNetwork, err)
	}
	return r.Send(r.PID(), messageReport{})
}

func (r *reporter) HandleMessage(from gen.PID, message any) error {
	if _, ok := message.(messageReport); ok == false {
		return nil
	}
	defer func() {
		if _, err := r.SendAfter(r.PID(), messageReport{}, r.options.RadarInterval); err != nil {
			r.Log().Debug("cni: radar: schedule a report: %s", err)
		}
	}()
	v, err := r.Call(nameLease, requestInspect{})
	if err != nil {
		r.Log().Debug("cni: radar: ask %s: %s", nameLease, err)
		r.check(radar.ServiceDown(r, signalNetwork))
		return nil
	}
	s, ok := v.(stats)
	if ok == false {
		return nil
	}
	if s.ready {
		r.check(radar.ServiceUp(r, signalNetwork))
	} else {
		r.check(radar.ServiceDown(r, signalNetwork))
	}
	r.check(radar.GaugeSet(r, metricLeases, float64(s.leases), nil))
	r.check(radar.GaugeSet(r, metricFreeSubnets, float64(s.free), nil))
	// A restarted lease actor counts from 0 again.
	if s.conflicts < r.conflicts {
		r.conflicts = 0
	}
	if d := s.conflicts - r.conflicts; d > 0 {
		r.check(radar.CounterAdd(r, metricConflicts, float64(d), nil))
	}
	r.conflicts = s.conflicts
	return nil
}

// check logs a failure to report to radar.
func (r *reporter) check(err error) {
	if err != nil {
		r.Log().Debug("cni: radar: %s", err)
	}
}
