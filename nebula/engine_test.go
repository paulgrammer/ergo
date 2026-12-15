package nebula

import (
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/slackhq/nebula/cert"
	"gopkg.in/yaml.v3"
)

// A host certificate carries the identity the application reports and is signed by
// the CA; it must not outlive the CA even when asked to.
func TestPKI_SignHost(t *testing.T) {
	p := newTestPKI(t)
	certPEM, keyPEM := p.host(t, "packager", "100.64.0.3/24", "media")

	c, _, err := cert.UnmarshalCertificateFromPEM(certPEM)
	if err != nil {
		t.Fatalf("parse host cert: %s", err)
	}
	ca, _, _ := cert.UnmarshalCertificateFromPEM(p.ca)
	if c.Name() != "packager" || c.Networks()[0].String() != "100.64.0.3/24" || c.Groups()[0] != "media" {
		t.Errorf("cert = %s %v %v", c.Name(), c.Networks(), c.Groups())
	}
	if c.CheckSignature(ca.PublicKey()) == false {
		t.Error("host cert is not signed by the CA")
	}
	if c.NotAfter().After(ca.NotAfter()) {
		t.Error("host cert outlives the CA")
	}
	if _, _, _, err := cert.UnmarshalPrivateKeyFromPEM(keyPEM); err != nil {
		t.Errorf("host key: %s", err)
	}
}

// PKI files are read at start and re-read on reload (rotation by replacing
// the files).
func TestEngine_LoadsPKIFiles(t *testing.T) {
	p := newTestPKI(t)
	c, k := p.host(t, "a", "100.64.0.2/24")
	dir := t.TempDir()
	write := func(name string, data []byte) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	e := &engine{options: applyDefaults(Options{
		CAFile:   write("ca.crt", p.ca),
		CertFile: write("host.crt", c),
		KeyFile:  write("host.key", k),
	})}
	if _, host, err := e.loadPKI(); err != nil || host.Name() != "a" {
		t.Fatalf("loadPKI from files: %v %v", host, err)
	}
	c2, k2 := p.host(t, "b", "100.64.0.3/24")
	write("host.crt", c2)
	write("host.key", k2)
	if _, host, _ := e.loadPKI(); host.Name() != "b" {
		t.Error("rotated files not picked up")
	}
}

func renderMap(t *testing.T, o Options) map[string]any {
	t.Helper()
	raw, err := render(applyDefaults(o), pki{ca: []byte("CA"), cert: []byte("CERT"), key: []byte("KEY")})
	if err != nil {
		t.Fatalf("render: %s", err)
	}
	var m map[string]any
	if err := yaml.Unmarshal([]byte(raw), &m); err != nil {
		t.Fatalf("rendered config is not YAML: %s\n%s", err, raw)
	}
	return m
}

func get(m map[string]any, path ...string) any {
	var v any = m
	for _, p := range path {
		mm, ok := v.(map[string]any)
		if ok == false {
			return nil
		}
		v = mm[p]
	}
	return v
}

// A member pins its lighthouses in both static_host_map and lighthouse.hosts,
// and relays through them by default, so two members that cannot punch through
// to each other still connect.
func TestRender_Member(t *testing.T) {
	m := renderMap(t, Options{
		Lighthouses: []Lighthouse{{Addr: "100.64.0.1/24", Underlay: []string{"lh.example.com:4242"}}},
	})
	if got := fmt.Sprint(get(m, "static_host_map", "100.64.0.1")); got != "[lh.example.com:4242]" {
		t.Errorf("static_host_map = %s", got)
	}
	if got := fmt.Sprint(get(m, "lighthouse", "hosts")); got != "[100.64.0.1]" {
		t.Errorf("lighthouse.hosts = %s", got)
	}
	if get(m, "lighthouse", "am_lighthouse") != false {
		t.Error("member rendered as lighthouse")
	}
	if get(m, "relay", "use_relays") != true || fmt.Sprint(get(m, "relay", "relays")) != "[100.64.0.1]" {
		t.Errorf("relay = %v", get(m, "relay"))
	}
	if get(m, "pki", "ca") != "CA" || get(m, "pki", "key") != "KEY" {
		t.Error("pki is not inlined")
	}
	if get(m, "listen", "port") != 0 || get(m, "listen", "host") != DefaultListenHost {
		t.Errorf("listen = %v", get(m, "listen"))
	}
	inbound := get(m, "firewall", "inbound").([]any)
	if len(inbound) != 1 || get(inbound[0].(map[string]any), "host") != FirewallAny {
		t.Errorf("default inbound firewall = %v", inbound)
	}
}

func TestRender_Lighthouse(t *testing.T) {
	m := renderMap(t, Options{AmLighthouse: true, AmRelay: true, AdvertiseAddrs: []string{"1.2.3.4:4242"}})
	if get(m, "lighthouse", "am_lighthouse") != true || get(m, "relay", "am_relay") != true {
		t.Errorf("lighthouse/relay flags = %v %v", get(m, "lighthouse"), get(m, "relay"))
	}
	if get(m, "listen", "port") != DefaultLighthousePort {
		t.Errorf("lighthouse port = %v", get(m, "listen", "port"))
	}
	if get(m, "static_host_map") != nil || get(m, "relay", "relays") != nil {
		t.Error("a lighthouse pins no one")
	}
	if fmt.Sprint(get(m, "lighthouse", "advertise_addrs")) != "[1.2.3.4:4242]" {
		t.Errorf("advertise_addrs = %v", get(m, "lighthouse", "advertise_addrs"))
	}
}

func TestRender_RejectsIncompleteLighthouse(t *testing.T) {
	_, err := render(applyDefaults(Options{Lighthouses: []Lighthouse{{Addr: "100.64.0.1"}}}), pki{})
	if err == nil {
		t.Fatal("rendered a lighthouse without an underlay address")
	}
}

func freeUDPPort(t *testing.T) int {
	t.Helper()
	c, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	return c.LocalAddr().(*net.UDPAddr).Port
}

// Two real Nebula instances on loopback, without tun devices so the test needs
// no privileges: the member must complete a handshake with the lighthouse and
// report it as a direct peer, and both must stop cleanly.
func TestEngine_MemberReachesLighthouse(t *testing.T) {
	if testing.Short() {
		t.Skip("starts real Nebula instances")
	}
	if raceEnabled {
		t.Skip("Nebula's disabled tun device has an upstream Close/Read race")
	}
	p := newTestPKI(t)
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	port := freeUDPPort(t)

	lhCert, lhKey := p.host(t, "lighthouse", "100.64.0.1/24", "lighthouse")
	lh := newEngine(applyDefaults(Options{
		CA: p.ca, Cert: lhCert, Key: lhKey,
		AmLighthouse: true, AmRelay: true,
		ListenHost: "127.0.0.1", ListenPort: port,
		TunDisabled: true, Logger: quiet,
	}))
	if err := lh.start(); err != nil {
		t.Fatalf("lighthouse start: %s", err)
	}
	defer lh.stop()

	mCert, mKey := p.host(t, "member", "100.64.0.2/24", "media")
	member := newEngine(applyDefaults(Options{
		CA: p.ca, Cert: mCert, Key: mKey,
		Lighthouses: []Lighthouse{{Addr: "100.64.0.1", Underlay: []string{fmt.Sprintf("127.0.0.1:%d", port)}}},
		ListenHost:  "127.0.0.1",
		TunDisabled: true, Logger: quiet,
	}))
	if err := member.start(); err != nil {
		t.Fatalf("member start: %s", err)
	}

	info := member.info()
	if info.Name != "member" || len(info.Addrs) != 1 || info.Addrs[0] != "100.64.0.2/24" {
		t.Errorf("member info = %+v", info)
	}

	deadline := time.Now().Add(10 * time.Second)
	for {
		peers := member.peers()
		if len(peers) == 1 && peers[0].Name == "lighthouse" {
			if peers[0].Relayed || peers[0].Remote == "" {
				t.Errorf("lighthouse peer should be direct: %+v", peers[0])
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no tunnel to the lighthouse, peers = %+v", peers)
		}
		time.Sleep(100 * time.Millisecond)
	}

	if err := member.reload(); err != nil {
		t.Errorf("reload: %s", err)
	}

	waited := make(chan error, 1)
	go func() { waited <- member.wait() }()
	member.stop()
	select {
	case err := <-waited:
		if err != nil {
			t.Errorf("Wait after Stop = %s, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Wait did not return after Stop")
	}

	// A stopped engine can be started again, as a supervisor restart does.
	if err := member.start(); err != nil {
		t.Fatalf("restart: %s", err)
	}
	member.stop()
}
