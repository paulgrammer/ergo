package nebula

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"ergo.services/actor/leader"
	"ergo.services/ergo/gen"
)

// Several signers (AuthorityOptions.Signers) elect a leader with
// ergo.services/actor/leader: only the leader issues certificates, rotates
// the CA and publishes the membership. The others refuse enrollments, so
// members move on to the next signer, and relay the leader's membership to
// the members that watch them.

const (
	electionClusterID = "nebula_signers"
	// rejoinInterval is how often an election joins configured peers it no
	// longer has, e.g. after leader's ghost TTL dropped one that was down.
	rejoinInterval = 2 * time.Second
)

// messageRole tells the signer what the election decided.
type messageRole struct {
	leading bool
	leader  gen.Atom // the leader's node; empty while there is none
}

// requestRole asks the election for the current role (a restarted signer).
type requestRole struct{}

type messageRejoin struct{}

func factoryElection() gen.ProcessBehavior {
	return &election{}
}

type election struct {
	leader.Actor
	peers []gen.Atom // the other signers
}

func (e *election) Init(args ...any) (leader.Options, error) {
	options := args[0].(AuthorityOptions)
	if slices.Contains(options.Signers, e.Node().Name()) == false {
		return leader.Options{}, fmt.Errorf("nebula: Authority.Signers must include this node, %s", e.Node().Name())
	}
	for _, p := range options.Signers {
		if p != e.Node().Name() {
			e.peers = append(e.peers, p)
		}
	}
	var bootstrap []gen.ProcessID
	for _, p := range e.peers {
		bootstrap = append(bootstrap, gen.ProcessID{Name: nameElection, Node: p})
	}
	e.SendAfter(e.PID(), messageRejoin{}, rejoinInterval)
	return leader.Options{
		ClusterID:      electionClusterID,
		Bootstrap:      bootstrap,
		MinClusterSize: options.MinSigners,
	}, nil
}

func (e *election) HandleMessage(from gen.PID, message any) error {
	if _, ok := message.(messageRejoin); ok {
		known := map[gen.Atom]bool{}
		for _, p := range e.Peers() {
			known[p.Node] = true
		}
		for _, p := range e.peers {
			if known[p] == false {
				e.Join(gen.ProcessID{Name: nameElection, Node: p})
			}
		}
		e.SendAfter(e.PID(), messageRejoin{}, rejoinInterval)
	}
	return nil
}

func (e *election) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	if _, ok := request.(requestRole); ok {
		return e.role(), nil
	}
	return gen.ErrUnsupported, nil
}

func (e *election) HandleBecomeLeader() error {
	e.Log().Info("nebula: this signer leads (term %d)", e.Term())
	e.tell()
	return nil
}

func (e *election) HandleBecomeFollower(l gen.PID) error {
	if l != (gen.PID{}) {
		e.Log().Info("nebula: %s leads the signers (term %d)", l.Node, e.Term())
	}
	e.tell()
	return nil
}

func (e *election) role() messageRole {
	if e.IsLeader() {
		return messageRole{leading: true, leader: e.Node().Name()}
	}
	return messageRole{leader: e.Leader().Node}
}

func (e *election) tell() {
	if err := e.Send(nameSigner, e.role()); err != nil {
		e.Log().Debug("nebula: tell the signer: %s", err)
	}
}

func (e *election) HandleInspect(from gen.PID, item ...string) map[string]string {
	peers := make([]string, 0, len(e.peers))
	for _, p := range e.peers {
		peers = append(peers, string(p))
	}
	slices.Sort(peers)
	// The leader actor adds its own keys (ergo:state, ergo:term, ...).
	return map[string]string{"configured_peers": strings.Join(peers, ",")}
}
