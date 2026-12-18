package raft

import (
	"errors"
	"fmt"

	"ergo.services/application/radar"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

// The metrics reported to radar (Options.Radar). radar adds a "node" label.
const (
	metricTerm      = "raft_term"
	metricCommit    = "raft_commit_index"
	metricApplied   = "raft_applied_index"
	metricLeader    = "raft_is_leader"
	metricVoters    = "raft_voters"
	metricProposals = "raft_proposals_total"
)

func factoryReporter() gen.ProcessBehavior {
	return &reporter{}
}

type messageReport struct{}

// reporter tells the radar application how the groups are: a readiness
// signal per group, and gauges for its term, indexes and members. It asks
// each group's actor, rather than following its events, so a restarted
// actor costs it nothing.
type reporter struct {
	act.Actor
	options Options
	signals map[string]gen.Atom // by group
}

func (r *reporter) Init(args ...any) error {
	r.options = args[0].(Options)
	r.signals = map[string]gen.Atom{}
	labels := []string{"group"}
	gauges := []struct{ name, help string }{
		{metricTerm, "The group's current term"},
		{metricCommit, "The last entry known to be committed"},
		{metricApplied, "The last entry applied to the state machine on this node"},
		{metricLeader, "1 if this node leads the group"},
		{metricVoters, "The group's voters"},
	}
	for _, g := range gauges {
		if err := radar.RegisterGauge(r, g.name, g.help, labels); err != nil {
			return fmt.Errorf("raft: radar: %w", err)
		}
	}
	if err := radar.RegisterCounter(r, metricProposals, "Proposals made on this node, by result",
		[]string{"group", "result"}); err != nil {
		return fmt.Errorf("raft: radar: %w", err)
	}
	for _, g := range r.options.Groups {
		signal := processName(g.Name)
		if err := radar.RegisterService(r, signal, radar.ProbeReadiness, 0); err != nil {
			return fmt.Errorf("raft: radar: register %s: %w", signal, err)
		}
		r.signals[g.Name] = signal
	}
	return r.Send(r.PID(), messageReport{})
}

func (r *reporter) HandleMessage(from gen.PID, message any) error {
	if _, ok := message.(messageReport); ok == false {
		return nil
	}
	defer func() { _, _ = r.SendAfter(r.PID(), messageReport{}, r.options.RadarInterval) }()
	for _, g := range r.options.Groups {
		v, err := r.CallWithTimeout(gen.ProcessID{Name: processName(g.Name), Node: r.Node().Name()}, requestStatus{Group: g.Name}, 10)
		if err != nil {
			r.Log().Debug("raft: radar: status of %s: %s", g.Name, err)
			_ = radar.ServiceDown(r, r.signals[g.Name])
			continue
		}
		out, _ := v.(reply)
		r.report(out.Status)
	}
	return nil
}

func (r *reporter) report(s GroupStatus) {
	labels := []string{s.Group}
	// Ready while there is a leader and this node has applied what it knows
	// is committed.
	if s.Leader != "" && s.Role != RoleNone && s.Applied >= s.Commit {
		_ = radar.ServiceUp(r, r.signals[s.Group])
	} else {
		_ = radar.ServiceDown(r, r.signals[s.Group])
	}
	leading := 0.0
	if s.Role == RoleLeader {
		leading = 1
	}
	_ = radar.GaugeSet(r, metricTerm, float64(s.Term), labels)
	_ = radar.GaugeSet(r, metricCommit, float64(s.Commit), labels)
	_ = radar.GaugeSet(r, metricApplied, float64(s.Applied), labels)
	_ = radar.GaugeSet(r, metricLeader, leading, labels)
	_ = radar.GaugeSet(r, metricVoters, float64(len(s.Voters)), labels)
}

// countProposal counts a proposal's result.
func countProposal(p gen.Process, group string, err error) {
	result := "ok"
	switch {
	case err == nil:
	case errors.Is(err, ErrNoLeader):
		result = "no_leader"
	case errors.Is(err, ErrLeaderChanged):
		result = "leader_changed"
	case errors.Is(err, ErrTimeout):
		result = "timeout"
	case errors.Is(err, ErrNotMember):
		result = "not_member"
	default:
		result = "error"
	}
	_ = radar.CounterAdd(p, metricProposals, 1, []string{group, result})
}
