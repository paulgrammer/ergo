package nebula

import (
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"regexp"
	"testing"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

type peersProbe struct {
	act.Actor
}

type peersResult struct {
	peers []Peer
	info  Info
	err   error
}

func (p *peersProbe) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	peers, err := Peers(p)
	if err != nil {
		return peersResult{err: err}, nil
	}
	info, err := GetInfo(p)
	return peersResult{peers: peers, info: info, err: err}, nil
}

func freeTCPPort(t *testing.T) uint16 {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return uint16(l.Addr().(*net.TCPAddr).Port)
}

// A hub (signer + lighthouse + relay) and a member that has no PKI at all: the
// member enrolls over Ergo, starts Nebula with the issued certificate and the
// lighthouse it learned from the signer, and completes a Nebula handshake with
// the hub. Tun devices are disabled so the test needs no privileges.
func TestNebula_MemberJoinsThroughHub(t *testing.T) {
	if testing.Short() {
		t.Skip("starts real Nebula instances")
	}
	if raceEnabled {
		t.Skip("Nebula's disabled tun device has an upstream Close/Read race")
	}
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	suffix := fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000)
	hubName := gen.Atom("hub" + suffix + "@localhost")
	memberName := gen.Atom("member" + suffix + "@localhost")
	hubErgo, memberErgo := freeTCPPort(t), freeTCPPort(t)
	lighthousePort := freeUDPPort(t)

	startHost := func(name gen.Atom, port uint16, o Options) gen.Node {
		nopt := gen.NodeOptions{Applications: []gen.ApplicationBehavior{CreateApp(o)}}
		nopt.Log.Level = gen.LogLevelError
		nopt.Network.Cookie = "nebula-test"
		nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "localhost", Port: port, PortRange: 1}}
		node, err := ergo.StartNode(name, nopt)
		if err != nil {
			t.Fatalf("start %s: %s", name, err)
		}
		t.Cleanup(node.Stop)
		return node
	}

	startHost(hubName, hubErgo, Options{
		AmLighthouse: true, AmRelay: true,
		ListenHost: "127.0.0.1", ListenPort: lighthousePort,
		TunDisabled: true, Logger: quiet,
		Authority: &AuthorityOptions{
			Network: netip.MustParsePrefix("100.64.0.0/24"),
			Lighthouses: []Lighthouse{{
				Node:     hubName,
				Addr:     "100.64.0.1",
				Underlay: []string{fmt.Sprintf("127.0.0.1:%d", lighthousePort)},
			}},
			CertTTL: time.Hour,
		},
		Enrollment: &Enrollment{Signers: []gen.Atom{hubName}, Groups: []string{"lighthouse"}},
	})
	member := startHost(memberName, memberErgo, Options{
		ListenHost: "127.0.0.1", TunDisabled: true, Logger: quiet,
		Enrollment: &Enrollment{
			Signers:       []gen.Atom{hubName},
			Groups:        []string{"media"},
			RetryInterval: 200 * time.Millisecond,
		},
	})
	route := gen.NetworkRoute{Route: gen.Route{Host: "localhost", Port: hubErgo}}
	if err := member.Network().AddRoute("^"+regexp.QuoteMeta(string(hubName))+"$", route, 10); err != nil {
		t.Fatal(err)
	}

	pid, err := member.Spawn(func() gen.ProcessBehavior { return &peersProbe{} }, gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(15 * time.Second)
	for {
		v, err := member.Call(pid, "peers")
		if err != nil {
			t.Fatal(err)
		}
		r := v.(peersResult)
		if r.err == nil && r.info.State == StateUp && len(r.peers) == 1 && r.peers[0].Name == string(hubName) {
			if r.info.Name != string(memberName) || r.info.Addrs[0] != "100.64.0.2/24" || r.info.Groups[0] != "media" {
				t.Errorf("member identity = %+v", r.info)
			}
			if r.peers[0].Relayed || r.peers[0].Addrs[0] != "100.64.0.1" {
				t.Errorf("hub peer = %+v, want a direct tunnel to 100.64.0.1", r.peers[0])
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("member never reached the hub: %+v", r)
		}
		time.Sleep(200 * time.Millisecond)
	}
}
