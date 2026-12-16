package dns

import (
	"context"
	"errors"
	"math/rand/v2"
	"net"
	"net/netip"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"ergo.services/ergo/gen"
	mdns "github.com/miekg/dns"
)

// server answers DNS over UDP and TCP from the directory.
type server struct {
	dir  *directory
	zone string
	ttl  uint32
	udp  *mdns.Server
	tcp  *mdns.Server

	warned atomic.Bool
	counts *queryCounts
}

func listen(dir *directory) (*server, error) {
	s := &server{dir: dir, zone: dir.options.Zone, ttl: uint32(dir.options.TTL / time.Second), counts: newQueryCounts()}
	if s.ttl == 0 {
		s.ttl = 1
	}
	pc, err := net.ListenPacket("udp", dir.options.Listen)
	if err != nil {
		return nil, err
	}
	l, err := net.Listen("tcp", dir.options.Listen)
	if err != nil {
		pc.Close()
		return nil, err
	}
	s.udp = &mdns.Server{PacketConn: pc, Handler: s}
	s.tcp = &mdns.Server{Listener: l, Handler: s}
	go s.udp.ActivateAndServe()
	go s.tcp.ActivateAndServe()
	return s, nil
}

func (s *server) addr() string {
	return s.udp.PacketConn.LocalAddr().String()
}

func (s *server) shutdown() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	s.udp.ShutdownContext(ctx)
	s.tcp.ShutdownContext(ctx)
}

func (s *server) ServeDNS(w mdns.ResponseWriter, r *mdns.Msg) {
	m := new(mdns.Msg)
	m.SetReply(r)
	if len(r.Question) != 1 {
		m.Rcode = mdns.RcodeFormatError
		w.WriteMsg(m)
		s.counts.add("invalid", m.Rcode)
		return
	}
	q := r.Question[0]
	name := strings.ToLower(q.Name)
	if name != s.zone && strings.HasSuffix(name, "."+s.zone) == false {
		s.counts.add("forward", s.forward(w, r))
		return
	}
	m.Authoritative = true
	m.RecursionAvailable = len(s.dir.options.Forward) > 0
	kind := s.answer(m, q, name)
	s.counts.add(kind, m.Rcode)
	if _, udp := w.RemoteAddr().(*net.UDPAddr); udp {
		size := mdns.MinMsgSize
		if opt := r.IsEdns0(); opt != nil {
			size = int(opt.UDPSize())
		}
		m.Truncate(size)
	}
	w.WriteMsg(m)
}

// answer fills m, and returns the kind of name asked, for metrics.
func (s *server) answer(m *mdns.Msg, q mdns.Question, name string) string {
	query, ok := parse(name, s.zone)
	if ok == false {
		s.nxdomain(m)
		return "invalid"
	}
	s.answerQuery(m, q, name, query)
	return query.kind
}

func (s *server) answerQuery(m *mdns.Msg, q mdns.Question, name string, query query) {
	switch query.kind {
	case "apex":
		switch q.Qtype {
		case mdns.TypeSOA:
			m.Answer = append(m.Answer, s.soa())
		case mdns.TypeNS:
			m.Answer = append(m.Answer, &mdns.NS{Hdr: s.hdr(s.zone, mdns.TypeNS), Ns: "ns." + s.zone})
		default:
			m.Ns = append(m.Ns, s.soa())
		}

	case "node":
		addrs, err := s.dir.nodeAddrs(query.node)
		if s.failed(m, err) {
			return
		}
		s.addrs(m, q, name, addrs)

	case "app":
		addrs, err := s.dir.appAddrs(query.app, query.tag)
		if err == nil && len(addrs) == 0 {
			err = errNoName
		}
		if s.failed(m, err) {
			return
		}
		// Shuffled, so that clients taking the first spread over all.
		rand.Shuffle(len(addrs), func(i, j int) { addrs[i], addrs[j] = addrs[j], addrs[i] })
		s.addrs(m, q, name, addrs)

	case "svc", "srv":
		svc, known := s.dir.options.Services[query.service]
		if known == false {
			s.nxdomain(m)
			return
		}
		instances := slices.Clone((*s.dir.services.Load())[query.service])
		rand.Shuffle(len(instances), func(i, j int) { instances[i], instances[j] = instances[j], instances[i] })
		if query.kind == "svc" {
			var addrs []netip.Addr
			for _, in := range instances {
				addrs = append(addrs, in.addrs...)
			}
			s.addrs(m, q, name, addrs)
			return
		}
		if q.Qtype != mdns.TypeSRV && q.Qtype != mdns.TypeANY {
			m.Ns = append(m.Ns, s.soa())
			return
		}
		for _, in := range instances {
			target := NodeName(in.node, s.zone)
			m.Answer = append(m.Answer, &mdns.SRV{
				Hdr:    s.hdr(name, mdns.TypeSRV),
				Weight: uint16(min(max(in.weight, 1), 65535)),
				Port:   svc.Port,
				Target: target,
			})
			// The targets' addresses, so that clients needn't ask again.
			for _, a := range in.addrs {
				m.Extra = append(m.Extra, s.addrRR(target, a))
			}
		}
		if len(instances) == 0 {
			m.Ns = append(m.Ns, s.soa())
		}
	}
}

// addrs answers A, AAAA or ANY with the matching addresses.
func (s *server) addrs(m *mdns.Msg, q mdns.Question, name string, addrs []netip.Addr) {
	for _, a := range addrs {
		if (q.Qtype == mdns.TypeA && a.Is4()) || (q.Qtype == mdns.TypeAAAA && a.Is6()) || q.Qtype == mdns.TypeANY {
			m.Answer = append(m.Answer, s.addrRR(name, a))
		}
	}
	if len(m.Answer) == 0 {
		m.Ns = append(m.Ns, s.soa()) // the name is there, without this type
	}
}

func (s *server) addrRR(name string, a netip.Addr) mdns.RR {
	if a.Is4() {
		return &mdns.A{Hdr: s.hdr(name, mdns.TypeA), A: a.AsSlice()}
	}
	return &mdns.AAAA{Hdr: s.hdr(name, mdns.TypeAAAA), AAAA: a.AsSlice()}
}

// failed answers an error: NXDOMAIN for a name the zone doesn't have,
// SERVFAIL when the registrar can't tell.
func (s *server) failed(m *mdns.Msg, err error) bool {
	switch {
	case err == nil:
		return false
	case errors.Is(err, errNoName):
		s.nxdomain(m)
	default:
		if errors.Is(err, gen.ErrUnsupported) && s.warned.CompareAndSwap(false, true) {
			s.dir.node.Log().Warning("dns: the registrar can't resolve applications: use one that can, such as etcd")
		}
		m.Rcode = mdns.RcodeServerFailure
	}
	return true
}

func (s *server) nxdomain(m *mdns.Msg) {
	m.Rcode = mdns.RcodeNameError
	m.Ns = append(m.Ns, s.soa())
}

func (s *server) hdr(name string, t uint16) mdns.RR_Header {
	return mdns.RR_Header{Name: name, Rrtype: t, Class: mdns.ClassINET, Ttl: s.ttl}
}

func (s *server) soa() mdns.RR {
	return &mdns.SOA{
		Hdr:     s.hdr(s.zone, mdns.TypeSOA),
		Ns:      "ns." + s.zone,
		Mbox:    "hostmaster." + s.zone,
		Serial:  uint32(time.Now().Unix()),
		Refresh: 60, Retry: 30, Expire: 3600,
		Minttl: s.ttl,
	}
}

// forward asks the upstream servers about a name outside the zone, and
// returns the rcode it answered.
func (s *server) forward(w mdns.ResponseWriter, r *mdns.Msg) int {
	network := "udp"
	if _, tcp := w.RemoteAddr().(*net.TCPAddr); tcp {
		network = "tcp"
	}
	c := &mdns.Client{Net: network, Timeout: DefaultLookupTimeout}
	for _, upstream := range s.dir.options.Forward {
		resp, _, err := c.Exchange(r, upstream)
		if err != nil {
			continue
		}
		resp.Id = r.Id
		w.WriteMsg(resp)
		return resp.Rcode
	}
	m := new(mdns.Msg)
	m.SetReply(r)
	m.Rcode = mdns.RcodeRefused
	if len(s.dir.options.Forward) > 0 {
		m.Rcode = mdns.RcodeServerFailure
	}
	w.WriteMsg(m)
	return m.Rcode
}
