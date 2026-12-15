package api

import (
	"errors"
	"slices"
	"sort"
	"time"

	"github.com/paulgrammer/ergo/nebula/examples/videoplatform/protocol"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"

	"github.com/paulgrammer/ergo/nebula"
)

const (
	pingInterval = 3 * time.Second
	// A worker that hasn't answered a ping for this long is not given jobs.
	workerTimeout = 10 * time.Second
)

// pickWorker asks the registry for the least busy live worker of a role.
type pickWorker struct {
	Role    string
	Exclude gen.Atom // a node that just failed the job
}

// listWorkers asks the registry for every worker it knows.
type listWorkers struct{}

// Worker is the registry's view of a worker, as the api's /workers shows it.
type Worker struct {
	Node     gen.Atom  `json:"node"`
	Role     string    `json:"role"`
	Addr     string    `json:"nebula_addr"`
	Alive    bool      `json:"alive"`
	Jobs     int       `json:"jobs"`
	Slots    int       `json:"slots"`
	LastSeen time.Time `json:"last_seen,omitzero"`
	Path     string    `json:"path,omitempty"` // how this node reaches it over Nebula
	pending  int       // jobs given since its last answer
}

type messageWatchMembership struct{}
type messagePing struct{}

// registry discovers the workers. The hub's signer publishes the Nebula
// membership - every enrolled node with its groups - and a node's role is its
// group, so the membership is the service catalogue. The registry pings each
// worker for its load, and hands out the least busy one.
type registry struct {
	act.Actor

	hub      gen.Atom
	watching bool
	workers  map[gen.Atom]*Worker
}

func (r *registry) Init(args ...any) error {
	r.hub = args[0].(gen.Atom)
	r.workers = make(map[gen.Atom]*Worker)
	r.Send(r.PID(), messageWatchMembership{})
	r.Send(r.PID(), messagePing{})
	return nil
}

func (r *registry) HandleMessage(from gen.PID, message any) error {
	switch m := message.(type) {
	case messageWatchMembership:
		r.watch()

	case messagePing:
		// Pings go out with Send: a worker that is gone only delays this loop,
		// not the scheduler.
		for _, w := range r.workers {
			name := protocol.NameTranscoder
			if w.Role == protocol.RolePackager {
				name = protocol.NamePackager
			}
			r.Send(gen.ProcessID{Name: name, Node: w.Node}, protocol.Ping{Role: w.Role})
		}
		r.SendAfter(r.PID(), messagePing{}, pingInterval)

	case gen.MessageDownEvent:
		// The hub restarted or the connection dropped: watch again.
		r.watching = false
		r.SendAfter(r.PID(), messageWatchMembership{}, 3*time.Second)

	case protocol.WorkerStatus:
		w, ok := r.workers[from.Node]
		if ok == false {
			return nil
		}
		if w.LastSeen.IsZero() || time.Since(w.LastSeen) > workerTimeout {
			r.Log().Info("worker %s (%s) is up: %d/%d jobs", w.Node, w.Role, m.Jobs, m.Slots)
		}
		w.Jobs, w.Slots, w.LastSeen, w.pending = m.Jobs, m.Slots, time.Now(), 0
	}
	return nil
}

func (r *registry) watch() {
	events, err := r.MonitorEvent(gen.Event{Name: nebula.MembershipEvent, Node: r.hub})
	if err != nil {
		r.Log().Warning("watching the membership on %s: %s", r.hub, err)
		r.SendAfter(r.PID(), messageWatchMembership{}, 3*time.Second)
		return
	}
	r.watching = true
	if len(events) > 0 {
		if m, ok := events[len(events)-1].Message.(nebula.Membership); ok {
			r.update(m)
		}
	}
}

func (r *registry) HandleEvent(message gen.MessageEvent) error {
	if m, ok := message.Message.(nebula.Membership); ok {
		r.update(m)
	}
	return nil
}

func (r *registry) update(m nebula.Membership) {
	seen := make(map[gen.Atom]bool)
	for _, member := range m.Members {
		role := ""
		switch {
		case slices.Contains(member.Groups, protocol.RoleTranscoder):
			role = protocol.RoleTranscoder
		case slices.Contains(member.Groups, protocol.RolePackager):
			role = protocol.RolePackager
		default:
			continue
		}
		seen[member.Node] = true
		w, ok := r.workers[member.Node]
		if ok == false {
			w = &Worker{Node: member.Node, Role: role}
			r.workers[member.Node] = w
			r.Log().Info("discovered %s %s at %s", role, member.Node, member.Addr)
		}
		w.Addr = member.Addr
	}
	for node := range r.workers {
		if seen[node] == false {
			delete(r.workers, node)
		}
	}
}

func (r *registry) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	switch q := request.(type) {
	case pickWorker:
		var best *Worker
		for _, w := range r.workers {
			if w.Role != q.Role || w.Node == q.Exclude || r.alive(w) == false || w.Jobs+w.pending >= w.Slots {
				continue
			}
			if best == nil || w.Jobs+w.pending < best.Jobs+best.pending {
				best = w
			}
		}
		if best == nil && q.Exclude != "" {
			// Nobody else: the excluded node may well be back.
			return r.HandleCall(from, ref, pickWorker{Role: q.Role})
		}
		if best == nil {
			return errors.New("no " + q.Role + " available"), nil
		}
		best.pending++
		return best.Node, nil

	case listWorkers:
		paths := make(map[string]string)
		if peers, err := nebula.Peers(r); err == nil {
			for _, p := range peers {
				paths[p.Name] = "direct"
				if p.Relayed {
					paths[p.Name] = "relayed"
				}
			}
		}
		list := []Worker{}
		for _, w := range r.workers {
			v := *w
			v.Alive = r.alive(w)
			v.Path = paths[string(w.Node)]
			list = append(list, v)
		}
		sort.Slice(list, func(i, j int) bool { return list[i].Node < list[j].Node })
		return list, nil
	}
	return errors.New("unknown request"), nil
}

func (r *registry) alive(w *Worker) bool {
	return w.LastSeen.IsZero() == false && time.Since(w.LastSeen) < workerTimeout
}
