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
type signer struct {
	act.Actor

	authority *authority
	token     gen.Ref
	issued    uint64
	rejected  uint64
}

func factorySigner() gen.ProcessBehavior {
	return &signer{}
}

func (s *signer) Init(args ...any) error {
	if len(args) == 0 {
		return fmt.Errorf("nebula signer: missing authority options")
	}
	options, ok := args[0].(AuthorityOptions)
	if ok == false {
		return fmt.Errorf("nebula signer: args[0] is not nebula.AuthorityOptions")
	}
	a, err := newAuthority(options)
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
	if options.Rotation != nil {
		s.rotate() // a step may have come due while the signer was down
	}
	s.publish()
	return nil
}

type messageRotate struct{}

func (s *signer) HandleMessage(from gen.PID, message any) error {
	if _, ok := message.(messageRotate); ok {
		if s.rotate() {
			s.publish()
		}
	}
	return nil
}

// rotate takes the next due step of a CA rotation, and schedules the next
// check. It reports whether the CAs changed.
func (s *signer) rotate() bool {
	defer s.SendAfter(s.PID(), messageRotate{}, s.authority.options.Rotation.CheckInterval)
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
	}
	return EnrollResponse{Error: "nebula signer: unsupported request"}, nil
}

func (s *signer) HandleCallName(name gen.Atom, from gen.PID, ref gen.Ref, request any) (any, error) {
	return s.HandleCall(from, ref, request)
}

func (s *signer) HandleInspect(from gen.PID, item ...string) map[string]string {
	m := s.authority.Membership()
	info := map[string]string{
		"members":     fmt.Sprintf("%d", len(m.Members)),
		"lighthouses": fmt.Sprintf("%d", len(m.Lighthouses)),
		"issued":      fmt.Sprintf("%d", s.issued),
		"rejected":    fmt.Sprintf("%d", s.rejected),
	}
	for k, v := range s.authority.rotation(time.Now()) {
		info[k] = v
	}
	return info
}

func (s *signer) enroll(from gen.PID, req EnrollRequest) EnrollResponse {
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
	if err := s.SendEvent(MembershipEvent, s.token, s.authority.Membership()); err != nil {
		s.Log().Warning("nebula signer: publish membership: %s", err)
	}
}
