package exec

import (
	"errors"
	"fmt"
	"time"

	"ergo.services/application/radar"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

// manager checks requests against the options, runs commands for Run, and
// spawns a session for each Start.
type manager struct {
	act.Actor
	options  Options
	sessions map[gen.PID]SessionInfo
	runs     int
}

func factoryManager() gen.ProcessBehavior {
	return &manager{}
}

func (m *manager) Init(args ...any) error {
	m.options = args[0].(Options)
	m.sessions = map[gen.PID]SessionInfo{}
	if m.options.Radar {
		return registerMetrics(m)
	}
	return nil
}

func (m *manager) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	local := from.Node == m.Node().Name()
	switch r := request.(type) {
	case requestStart:
		p, err := m.options.resolve(r.Cmd, from.Node, local)
		if err != nil {
			return m.refuse(from, r.Cmd, err), nil
		}
		if m.busy() {
			m.count(p.metric, "busy")
			return reply{Error: fmt.Sprintf("exec: %d commands run already", m.options.MaxSessions)}, nil
		}
		var ospid int
		pid, err := m.Spawn(factorySession, gen.ProcessOptions{LinkParent: true}, m.options, p, from, &ospid)
		if err != nil {
			m.count(p.metric, "error")
			return reply{Error: fmt.Sprintf("exec: %s: %s", p.label, err)}, nil
		}
		m.MonitorPID(pid)
		m.sessions[pid] = SessionInfo{Session: pid, Tag: p.tag, Caller: from, Command: p.label, TTY: p.tty, OSPID: ospid, Started: time.Now()}
		m.Log().Info("%s started %q (session %s, pid %d)", from, p.label, pid, ospid)
		m.gauges()
		return reply{Session: pid}, nil

	case requestRun:
		p, err := m.options.resolve(r.Cmd, from.Node, local)
		if err != nil {
			return m.refuse(from, r.Cmd, err), nil
		}
		if p.tty {
			return reply{Error: "exec: Run has no terminal: use Start"}, nil
		}
		if m.busy() {
			m.count(p.metric, "busy")
			return reply{Error: fmt.Sprintf("exec: %d commands run already", m.options.MaxSessions)}, nil
		}
		if p.timeout <= 0 {
			p.timeout = m.options.RunTimeout
		}
		m.runs++
		m.gauges()
		m.Log().Info("%s runs %q", from, p.label)
		node, self, o := m.Node(), m.PID(), m.options
		go func() {
			res, err := runCollect(p, o.MaxOutput, o.KillGrace)
			if err != nil {
				err = fmt.Errorf("exec: %s: %w", p.label, err)
			}
			node.Send(self, messageRunDone{to: from, ref: ref, result: res, err: err, metric: p.metric})
		}()
		return nil, nil // the goroutine answers

	case requestList:
		all := local || m.options.Anything.allows(from.Node)
		list := []SessionInfo{}
		for _, s := range m.sessions {
			if all || s.Caller.Node == from.Node {
				list = append(list, s)
			}
		}
		return reply{Sessions: list}, nil
	}
	return reply{Error: fmt.Sprintf("exec: unknown request %T", request)}, nil
}

func (m *manager) HandleMessage(from gen.PID, message any) error {
	switch msg := message.(type) {
	case messageRunDone:
		m.runs--
		m.gauges()
		r := reply{Result: msg.result}
		if msg.err != nil {
			r = reply{Error: msg.err.Error()}
			m.count(msg.metric, "error")
		} else {
			m.count(msg.metric, result(msg.result.Code, msg.result.Signal, msg.result.TimedOut))
		}
		m.SendResponse(msg.to, msg.ref, r)
	case gen.MessageDownPID:
		delete(m.sessions, msg.PID)
		m.gauges()
	}
	return nil
}

func (m *manager) busy() bool {
	return len(m.sessions)+m.runs >= m.options.MaxSessions
}

func (m *manager) refuse(from gen.PID, cmd Cmd, err error) reply {
	r := reply{Error: err.Error()}
	switch {
	case errors.Is(err, errDenied):
		r.Denied = true
		m.count(metricCommand(cmd), "denied")
		m.Log().Warning("refused %s: %s", from, err)
	case errors.Is(err, errUnknown):
		r.Unknown = true
	}
	return r
}

func (m *manager) HandleInspect(from gen.PID, item ...string) map[string]string {
	return map[string]string{
		"sessions":     fmt.Sprint(len(m.sessions)),
		"runs":         fmt.Sprint(m.runs),
		"max_sessions": fmt.Sprint(m.options.MaxSessions),
		"commands":     fmt.Sprint(len(m.options.Commands)),
	}
}

func (m *manager) count(command, result string) {
	if m.options.Radar {
		countCommand(m, command, result)
	}
}

func (m *manager) gauges() {
	if m.options.Radar {
		radar.GaugeSet(m, metricRunning, float64(len(m.sessions)), []string{"session"})
		radar.GaugeSet(m, metricRunning, float64(m.runs), []string{"run"})
	}
}
