package nebula

import (
	"fmt"
	"time"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

// signer serves enrollment requests with the certificate authority and
// publishes the membership to MembershipEvent, which every enrolled node
// monitors.
//
// With AuthorityOptions.Signers, several signers share the Store and an
// election (election.go) picks the one that acts: the leader enrolls,
// rotates and publishes; a follower refuses enrollments and relays the
// leader's membership to whoever watches it.
type signer struct {
	act.Actor

	options   AuthorityOptions
	authority *authority
	token     gen.Ref
	issued    uint64
	rejected  uint64

	elected bool     // several signers: the election decides
	leading bool     // this signer acts
	leader  gen.Atom // the leading signer, when known
	relay   gen.Atom // the leader whose membership is relayed
	rotator gen.CancelFunc
	// last is the membership last published: the leader's, on a follower.
	last Membership
}

func factorySigner() gen.ProcessBehavior {
	return &signer{}
}

type messageRotate struct{}

// messageAskRole makes a signer that runs with an election ask it the role:
// at start, the election may not be there yet.
type messageAskRole struct{}

func (s *signer) Init(args ...any) error {
	if len(args) == 0 {
		return fmt.Errorf("nebula signer: missing authority options")
	}
	options, ok := args[0].(AuthorityOptions)
	if ok == false {
		return fmt.Errorf("nebula signer: args[0] is not nebula.AuthorityOptions")
	}
	s.options = options
	s.elected = len(options.Signers) > 1
	check := options
	if s.elected {
		// Only the leader writes to the shared store: on an empty one, every
		// signer would create a CA of its own. Build the authority without
		// saving, to check the options now; the leader loads the real one.
		check.Store = readOnlyStore{options.Store}
	}
	a, err := newAuthority(check)
	if err != nil {
		return err
	}
	s.authority = a

	// Buffer the latest membership: a member subscribing gets it right away.
	token, err := s.RegisterEvent(MembershipEvent, gen.EventOptions{Buffer: 1})
	if err != nil {
		return fmt.Errorf("nebula signer: register event %q: %w", MembershipEvent, err)
	}
	s.token = token

	if s.elected {
		// A follower until the election says otherwise.
		s.Send(s.PID(), messageAskRole{})
		return nil
	}
	s.lead()
	return nil
}

func (s *signer) HandleMessage(from gen.PID, message any) error {
	switch m := message.(type) {
	case messageRotate:
		s.rotator = nil
		if s.leading == false {
			return nil
		}
		if s.rotate() {
			s.publish()
		}

	case messageAskRole:
		v, err := s.Call(gen.ProcessID{Name: nameElection, Node: s.Node().Name()}, requestRole{})
		if r, ok := v.(messageRole); err == nil && ok {
			s.setRole(r)
			return nil
		}
		s.SendAfter(s.PID(), messageAskRole{}, 100*time.Millisecond)

	case messageRole:
		s.setRole(m)

	case gen.MessageDownEvent:
		// The leader we relay went away: wait for the election to name the next.
		if m.Event.Node == s.relay {
			s.relay = ""
		}
	}
	return nil
}

// HandleEvent relays the leader's membership, on a follower.
func (s *signer) HandleEvent(message gen.MessageEvent) error {
	if m, ok := message.Message.(Membership); ok && s.leading == false && message.Event.Node == s.relay {
		s.send(m)
	}
	return nil
}

func (s *signer) setRole(r messageRole) {
	if r.leading {
		if s.leading == false {
			// The other signers may have issued and rotated meanwhile: start
			// from what the shared store holds.
			a, err := newAuthority(s.options)
			if err != nil {
				s.Log().Error("nebula signer: load the authority to lead: %s", err)
				return
			}
			s.authority = a
			s.lead()
		}
		return
	}
	s.leading = false
	s.leader = r.leader
	if s.rotator != nil {
		s.rotator()
		s.rotator = nil
	}
	if r.leader == "" || r.leader == s.relay {
		return
	}
	if s.relay != "" {
		s.DemonitorEvent(gen.Event{Name: MembershipEvent, Node: s.relay})
		s.relay = ""
	}
	events, err := s.MonitorEvent(gen.Event{Name: MembershipEvent, Node: r.leader})
	if err != nil {
		s.Log().Warning("nebula signer: relay the membership of %s: %s", r.leader, err)
		return
	}
	s.relay = r.leader
	if len(events) > 0 {
		if m, ok := events[len(events)-1].Message.(Membership); ok {
			s.send(m)
		}
	}
}

// lead makes this signer the one that acts.
func (s *signer) lead() {
	if s.relay != "" {
		s.DemonitorEvent(gen.Event{Name: MembershipEvent, Node: s.relay})
		s.relay = ""
	}
	s.leading, s.leader = true, s.Node().Name()
	if s.options.Rotation != nil {
		s.rotate() // a step may have come due while no signer was checking
	}
	s.publish()
}

// rotate takes the next due step of a CA rotation, and schedules the next
// check. It reports whether the CAs changed.
func (s *signer) rotate() bool {
	defer func() {
		s.rotator, _ = s.SendAfter(s.PID(), messageRotate{}, s.options.Rotation.CheckInterval)
	}()
	step, err := s.authority.rotate(time.Now())
	if err != nil {
		s.Log().Error("nebula signer: ca rotation: %s", err)
		return false
	}
	switch step {
	case rotateStaged:
		s.Log().Info("nebula signer: ca rotation: new ca staged, trusted now, signing from %s",
			s.authority.cas[len(s.authority.cas)-1].ActivateAt.Format(time.RFC3339))
	case rotatePromoted:
		s.Log().Info("nebula signer: ca rotation: new ca %s signs now; members renew", s.authority.prints[0])
	case rotateRetired:
		s.Log().Info("nebula signer: ca rotation: old ca retired from the trust bundle")
	default:
		return false
	}
	return true
}

func (s *signer) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	switch r := request.(type) {
	case EnrollRequest:
		return s.enroll(from, r), nil
	case requestInspect:
		return s.HandleInspect(from), nil
	}
	return EnrollResponse{Error: "nebula signer: unsupported request"}, nil
}

func (s *signer) HandleCallName(name gen.Atom, from gen.PID, ref gen.Ref, request any) (any, error) {
	return s.HandleCall(from, ref, request)
}

func (s *signer) HandleInspect(from gen.PID, item ...string) map[string]string {
	m := s.last
	info := map[string]string{
		"members":     fmt.Sprintf("%d", len(m.Members)),
		"lighthouses": fmt.Sprintf("%d", len(m.Lighthouses)),
		"issued":      fmt.Sprintf("%d", s.issued),
		"rejected":    fmt.Sprintf("%d", s.rejected),
		"leading":     fmt.Sprintf("%t", s.leading),
		"leader":      string(s.leader),
	}
	if s.leading {
		// A follower's authority is a snapshot, not the CA in use.
		for k, v := range s.authority.rotation(time.Now()) {
			info[k] = v
		}
	}
	return info
}

// readOnlyStore lets a signer that doesn't lead build an authority from the
// shared store without writing to it.
type readOnlyStore struct {
	Store
}

func (readOnlyStore) SaveCAs([]CA) error    { return nil }
func (readOnlyStore) SaveLease(Lease) error { return nil }

func (s *signer) enroll(from gen.PID, req EnrollRequest) EnrollResponse {
	if s.leading == false {
		// Not counted as rejected: the member asks the next signer.
		if s.leader == "" {
			return EnrollResponse{Error: fmt.Sprintf("nebula signer: %s is not the leader, and no signer leads now", s.Node().Name())}
		}
		return EnrollResponse{Error: fmt.Sprintf("nebula signer: %s is not the leader (%s is)", s.Node().Name(), s.leader)}
	}
	// The Ergo handshake authenticated the connection the request came over,
	// so the sending node is known. A node may only enroll as itself.
	if req.Node != from.Node {
		s.rejected++
		s.Log().Warning("nebula signer: %s tried to enroll as %s", from.Node, req.Node)
		return EnrollResponse{Error: fmt.Sprintf("nebula signer: node %s may not enroll as %s", from.Node, req.Node)}
	}

	credentials, err := s.authority.Enroll(req)
	if err != nil {
		s.rejected++
		s.Log().Warning("nebula signer: enroll %s: %s", req.Node, err)
		return EnrollResponse{Error: err.Error()}
	}
	s.issued++
	s.Log().Info("nebula signer: issued %s for %s, valid until %s",
		credentials.Addr, req.Node, credentials.NotAfter.Format("2006-01-02 15:04"))
	s.publish()
	return EnrollResponse{Credentials: credentials}
}

func (s *signer) publish() {
	s.send(s.authority.Membership())
}

func (s *signer) send(m Membership) {
	s.last = m
	if err := s.SendEvent(MembershipEvent, s.token, m); err != nil {
		s.Log().Warning("nebula signer: publish membership: %s", err)
	}
}
