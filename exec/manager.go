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
	// Sessions with a command in a container, until it starts (starting)
	// or, for Run, ends (running). They answer the caller then.
	starting map[gen.PID]waiting
	running  map[gen.PID]waiting
}

// waiting is a caller waiting for a session in a container.
type waiting struct {
	to     gen.PID
	ref    gen.Ref
	metric string
	where  string
	info   SessionInfo
}

func factoryManager() gen.ProcessBehavior {
	return &manager{}
}

func (m *manager) Init(args ...any) error {
	m.options = args[0].(Options)
	m.sessions = map[gen.PID]SessionInfo{}
	m.starting = map[gen.PID]waiting{}
	m.running = map[gen.PID]waiting{}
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
		pid, err := m.Spawn(factorySession, gen.ProcessOptions{LinkParent: true}, m.options, p, from, sessionMode{ospid: &ospid})
		if err != nil {
			m.count(p.metric, "error")
			return reply{Error: fmt.Sprintf("exec: %s: %s", p.label, err)}, nil
		}
		m.MonitorPID(pid)
		info := SessionInfo{Session: pid, Tag: p.tag, Caller: from, Command: p.label, TTY: p.tty, OSPID: ospid, Started: time.Now(),
			Image: p.image, Container: p.container}
		if p.host() == false {
			// It answers once the command started.
			m.starting[pid] = waiting{to: from, ref: ref, metric: p.metric, where: p.where(), info: info}
			return nil, nil
		}
		m.sessions[pid] = info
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
		if p.host() == false {
			// A session runs it, and answers.
			pid, err := m.Spawn(factorySession, gen.ProcessOptions{LinkParent: true}, m.options, p, from, sessionMode{run: true, to: from, ref: ref})
			if err != nil {
				m.count(p.metric, "error")
				return reply{Error: fmt.Sprintf("exec: %s: %s", p.label, err)}, nil
			}
			if err := m.MonitorPID(pid); err != nil {
				m.Log().Warning("monitor session %s: %s", pid, err)
			}
			m.running[pid] = waiting{to: from, ref: ref, metric: p.metric}
			m.runs++
			m.gauges()
			m.Log().Info("%s runs %q in %s", from, p.label, p.where())
			return nil, nil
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
	case messageStarted:
		w, ok := m.starting[from]
		if ok == false {
			return nil
		}
		delete(m.starting, from)
		if msg.err != nil {
			m.count(w.metric, "error")
			m.answer(w.to, w.ref, reply{Error: msg.err.Error()})
			return nil
		}
		w.info.Started = time.Now()
		m.sessions[from] = w.info
		m.Log().Info("%s started %q in %s (session %s)", w.to, w.info.Command, w.where, from)
		m.gauges()
		m.answer(w.to, w.ref, reply{Session: from})
	case messageRunDone:
		delete(m.running, from) // from a session in a container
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
		// A session that ended normally has answered, or its answer is on
		// its way.
		if w, ok := m.starting[msg.PID]; ok && msg.Reason != gen.TerminateReasonNormal {
			delete(m.starting, msg.PID)
			m.count(w.metric, "error")
			m.answer(w.to, w.ref, reply{Error: fmt.Sprintf("exec: %s: %s", w.info.Command, msg.Reason)})
		}
		if w, ok := m.running[msg.PID]; ok && msg.Reason != gen.TerminateReasonNormal {
			delete(m.running, msg.PID)
			m.runs--
			m.count(w.metric, "error")
			m.answer(w.to, w.ref, reply{Error: fmt.Sprintf("exec: the command ended with its session: %s", msg.Reason)})
		}
		m.gauges()
	}
	return nil
}

func (m *manager) busy() bool {
	return len(m.sessions)+len(m.starting)+m.runs >= m.options.MaxSessions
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

// answer answers a caller that waited for a session in a container.
func (m *manager) answer(to gen.PID, ref gen.Ref, r reply) {
	if err := m.SendResponse(to, ref, r); err != nil {
		m.Log().Warning("answer %s: %s", to, err)
	}
}
