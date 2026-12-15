// Command managed runs a self-hosted managed Nebula network, in the spirit of
// Defined Networking's Managed Nebula: a controller runs the network, hosts
// just join it. Nothing here is application code - the hosts get a VPN
// interface any program can use.
//
//	controller  the certificate authority (enrollment, renewal, automatic CA
//	            rotation), the lighthouse and the relay. Its state - CAs and
//	            address leases - is kept on disk. A read-only HTTP API shows
//	            the network: CAs, rotation progress and hosts.
//	host        enrolls with the controller - no certificates to configure -
//	            and keeps its Nebula interface up, renewing as it goes.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"net/netip"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
	"ergo.services/ergo/meta"
	"github.com/slackhq/nebula/cert"

	"github.com/paulgrammer/ergo/nebula"
)

func main() {
	role := flag.String("role", "", "controller or host")
	controller := flag.String("controller", "controller@controller", "the controller's Ergo node name")
	controllerAddr := flag.String("controller-addr", "controller", "the controller's host")
	network := flag.String("network", "100.64.0.0/24", "Nebula network (controller)")
	data := flag.String("data", "/var/lib/nebula", "where the controller keeps its CAs and leases")
	caTTL := flag.Duration("ca-ttl", nebula.DefaultCATTL, "lifetime of a CA (controller)")
	certTTL := flag.Duration("cert-ttl", nebula.DefaultCertTTL, "lifetime of host certificates (controller)")
	before := flag.Duration("rotate-before", nebula.DefaultRotateBefore, "start a CA rotation this long before the CA expires (controller)")
	stage := flag.Duration("rotate-stage", nebula.DefaultRotateStage, "trust a new CA this long before it signs (controller)")
	check := flag.Duration("rotate-check", nebula.DefaultRotateCheckInterval, "how often to check for a rotation step (controller)")
	httpPort := flag.Uint("http-port", 8095, "status API port (controller)")
	groups := flag.String("groups", "", "comma-separated groups to ask for (host)")
	flag.Parse()

	host, _ := os.Hostname()
	ctrl := gen.Atom(*controller)
	nopt := gen.NodeOptions{}
	nopt.Log.Level = gen.LogLevelInfo
	nopt.Network.Cookie = envOr("ERGO_COOKIE", "nebula-managed")
	name := gen.Atom("host@" + host)

	switch *role {
	case "controller":
		store, err := nebula.NewFileStore(*data)
		fail(err)
		prefix := netip.MustParsePrefix(*network)
		options := nebula.Options{
			AmLighthouse: true,
			AmRelay:      true,
			TunDisabled:  true, // it runs the network, it doesn't use it
			Authority: &nebula.AuthorityOptions{
				Network: prefix,
				Store:   store,
				CAName:  "managed nebula",
				CATTL:   *caTTL,
				CertTTL: *certTTL,
				Lighthouses: []nebula.Lighthouse{{
					Node:     ctrl,
					Addr:     prefix.Addr().Next().String(),
					Underlay: []string{fmt.Sprintf("%s:%d", *controllerAddr, nebula.DefaultLighthousePort)},
				}},
				// Opt in: rotate the CA before it expires, with no downtime.
				Rotation: &nebula.CARotation{Before: *before, Stage: *stage, CheckInterval: *check},
			},
			Enrollment: &nebula.Enrollment{Signers: []gen.Atom{ctrl}, Groups: []string{"controller"}},
		}
		nopt.Applications = []gen.ApplicationBehavior{nebula.CreateApp(options)}
		nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "0.0.0.0", Port: gen.DefaultPort}}
		node, err := ergo.StartNode(ctrl, nopt)
		fail(err)
		_, err = node.SpawnRegister("status", func() gen.ProcessBehavior { return &status{} }, gen.ProcessOptions{},
			uint16(*httpPort), prefix.String(), *options.Authority.Rotation)
		fail(err)
		node.Wait()

	case "host":
		var g []string
		if *groups != "" {
			g = strings.Split(*groups, ",")
		}
		nopt.Applications = []gen.ApplicationBehavior{nebula.CreateApp(nebula.Options{
			Enrollment: &nebula.Enrollment{Signers: []gen.Atom{ctrl}, Groups: append([]string{"host"}, g...)},
		})}
		node, err := ergo.StartNode(name, nopt)
		fail(err)
		// The controller is reached over the underlay.
		route := gen.NetworkRoute{Route: gen.Route{Host: *controllerAddr, Port: gen.DefaultPort}}
		fail(node.Network().AddRoute("^"+regexp.QuoteMeta(*controller)+"$", route, 10))
		node.Wait()

	default:
		fmt.Fprintln(os.Stderr, "-role must be controller or host")
		os.Exit(2)
	}
}

// Status is what GET /status answers.
type Status struct {
	Network     string              `json:"network"`
	Rotation    Rotation            `json:"rotation"`
	CAs         []CA                `json:"cas"`
	Lighthouses []nebula.Lighthouse `json:"lighthouses"`
	Hosts       []Host              `json:"hosts"`
	Updated     time.Time           `json:"updated"`
}

type Rotation struct {
	Before string `json:"before"`
	Stage  string `json:"stage"`
}

// CA is one CA in the trust bundle. Role: signing, staged (trusted, signs
// soon) or retiring (trusted until no certificate from it is left).
type CA struct {
	Name        string    `json:"name"`
	Fingerprint string    `json:"fingerprint"`
	Role        string    `json:"role"`
	NotBefore   time.Time `json:"not_before"`
	NotAfter    time.Time `json:"not_after"`
}

type Host struct {
	Node    gen.Atom `json:"node"`
	Addr    string   `json:"addr"`
	Groups  []string `json:"groups"`
	Online  bool     `json:"online"`           // has a tunnel to the lighthouse
	Remote  string   `json:"remote,omitempty"` // its underlay address, as the lighthouse sees it
	Relayed bool     `json:"relayed,omitempty"`
}

type refresh struct{}

// status follows the controller's own membership event and Nebula peers, and
// serves them read-only over HTTP.
type status struct {
	act.Actor
	network    string
	rotation   nebula.CARotation
	membership nebula.Membership
	current    atomic.Pointer[Status]
}

func (s *status) Init(args ...any) error {
	port := args[0].(uint16)
	s.network = args[1].(string)
	s.rotation = args[2].(nebula.CARotation)
	s.current.Store(&Status{Network: s.network})

	events, err := s.MonitorEvent(gen.Event{Name: nebula.MembershipEvent, Node: s.Node().Name()})
	if err != nil {
		return err
	}
	if len(events) > 0 {
		s.membership = events[len(events)-1].Message.(nebula.Membership)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		enc.Encode(s.current.Load())
	})
	server, err := meta.CreateWebServer(meta.WebServerOptions{Host: "0.0.0.0", Port: port, Handler: mux})
	if err != nil {
		return err
	}
	if _, err := s.SpawnMeta(server, gen.MetaOptions{}); err != nil {
		return err
	}
	s.Log().Info("status API on http://0.0.0.0:%d/status", port)
	s.Send(s.PID(), refresh{})
	return nil
}

func (s *status) HandleEvent(message gen.MessageEvent) error {
	if m, ok := message.Message.(nebula.Membership); ok {
		s.membership = m
		s.update()
	}
	return nil
}

func (s *status) HandleMessage(from gen.PID, message any) error {
	switch message.(type) {
	case refresh:
		s.update()
		s.SendAfter(s.PID(), refresh{}, 2*time.Second)
	case gen.MessageDownEvent:
		return fmt.Errorf("membership event gone")
	}
	return nil
}

func (s *status) update() {
	st := &Status{
		Network:     s.network,
		Rotation:    Rotation{Before: s.rotation.Before.String(), Stage: s.rotation.Stage.String()},
		CAs:         cas(s.membership),
		Lighthouses: s.membership.Lighthouses,
		Updated:     time.Now().UTC(),
	}
	peers := map[string]nebula.Peer{}
	if list, err := nebula.Peers(s); err == nil {
		for _, p := range list {
			peers[p.Name] = p
		}
	}
	for _, m := range s.membership.Members {
		if slices.Contains(m.Groups, "controller") {
			continue
		}
		h := Host{Node: m.Node, Addr: m.Addr, Groups: m.Groups}
		if p, ok := peers[string(m.Node)]; ok {
			h.Online, h.Remote, h.Relayed = true, p.Remote, p.Relayed
		}
		st.Hosts = append(st.Hosts, h)
	}
	s.current.Store(st)
}

// cas reads the trust bundle. A CA other than the signing one is staged if it
// is newer, retiring if it is older.
func cas(m nebula.Membership) []CA {
	var list []CA
	var signing time.Time
	rest := m.Trust
	for len(rest) > 0 {
		c, r, err := cert.UnmarshalCertificateFromPEM(rest)
		if err != nil {
			break
		}
		rest = r
		fp, _ := c.Fingerprint()
		ca := CA{Name: c.Name(), Fingerprint: fp, NotBefore: c.NotBefore(), NotAfter: c.NotAfter()}
		if fp == m.Signing {
			ca.Role, signing = "signing", c.NotBefore()
		}
		list = append(list, ca)
	}
	for i := range list {
		switch {
		case list[i].Role != "":
		case list[i].NotBefore.After(signing):
			list[i].Role = "staged"
		default:
			list[i].Role = "retiring"
		}
	}
	return list
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func fail(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
