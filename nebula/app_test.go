package nebula

import (
	"net/netip"
	"reflect"
	"testing"

	"ergo.services/ergo/gen"
)

func load(o Options) (gen.ApplicationSpec, error) {
	return CreateApp(o).(*nebulaApp).Load()
}

// Without a way to get a certificate there is nothing to run; failing in Load
// makes that an application start error instead of a tunnel actor that dies
// in a loop.
func TestLoad_RejectsBadOptions(t *testing.T) {
	p := newTestPKI(t)
	c, k := p.host(t, "a", "100.64.0.2/24")
	for name, o := range map[string]Options{
		"no pki, no enrollment": {},
		"broken pki":            {CA: p.ca, Cert: []byte("junk"), Key: k},
		"missing key":           {CA: p.ca, Cert: c},
		"pki and enrollment":    {CA: p.ca, Cert: c, Key: k, Enrollment: &Enrollment{Signers: []gen.Atom{"s@h"}}},
		"enrollment, no signer": {Enrollment: &Enrollment{}},
		"authority, no network": {Enrollment: &Enrollment{Signers: []gen.Atom{"s@h"}}, Authority: &AuthorityOptions{}},
		"lighthouse, no underlay": {CA: p.ca, Cert: c, Key: k,
			Lighthouses: []Lighthouse{{Addr: "100.64.0.1"}}},
	} {
		if _, err := load(o); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := load(Options{CA: p.ca, Cert: c, Key: k}); err != nil {
		t.Errorf("valid inline PKI rejected: %s", err)
	}
	if _, err := load(Options{Enrollment: &Enrollment{Signers: []gen.Atom{"s@h"}}}); err != nil {
		t.Errorf("enrollment rejected: %s", err)
	}
}

// Lookup, enrollment and remote subscribers depend on these types being on
// every node, and the application spec is the only place that registers them.
func TestLoad_RegistersWireTypes(t *testing.T) {
	spec, err := load(Options{Enrollment: &Enrollment{Signers: []gen.Atom{"s@h"}}})
	if err != nil {
		t.Fatalf("Load: %s", err)
	}
	registered := make(map[reflect.Type]bool)
	for _, v := range spec.Network.RegisterTypes {
		registered[reflect.TypeOf(v)] = true
	}
	for _, want := range []any{Info{}, Peer{}, MessageUp{}, MessageDown{}, requestInfo{},
		Lighthouse{}, Member{}, Credentials{}, Membership{}, EnrollRequest{}, EnrollResponse{}} {
		if registered[reflect.TypeOf(want)] == false {
			t.Errorf("spec.Network.RegisterTypes is missing %T", want)
		}
	}
	if len(spec.Group) != 1 || spec.Group[0].Name != nameSup {
		t.Errorf("group is %v, want the one supervisor %q", spec.Group, nameSup)
	}
}

// The supervisor reads the options from the env, so they have to be the
// normalized ones - otherwise every default CreateApp filled in is lost.
func TestLoad_SeedsNormalizedOptions(t *testing.T) {
	spec, err := load(Options{
		Routes:     []Route{{Match: "b@.*", Host: "100.64.0.2"}},
		Enrollment: &Enrollment{Signers: []gen.Atom{"s@h"}},
		Authority:  &AuthorityOptions{Network: netip.MustParsePrefix("100.64.0.0/24")},
	})
	if err != nil {
		t.Fatalf("Load: %s", err)
	}
	o, ok := spec.Env["options"].(Options)
	if ok == false {
		t.Fatalf("env 'options' is %T", spec.Env["options"])
	}
	if r := o.Routes[0]; r.Port != gen.DefaultPort || r.Weight != DefaultRouteWeight {
		t.Errorf("route defaults not applied: %+v", r)
	}
	if o.Enrollment.ErgoPort != gen.DefaultPort || o.Enrollment.RetryInterval != DefaultRetryInterval {
		t.Errorf("enrollment defaults not applied: %+v", o.Enrollment)
	}
	if o.Authority.Store == nil || o.Authority.CertTTL != DefaultCertTTL || o.Authority.CAName != DefaultCAName {
		t.Errorf("authority defaults not applied: %+v", o.Authority)
	}
	if o.Firewall == nil || o.Logger == nil || o.ListenHost != DefaultListenHost || o.newPlane == nil {
		t.Error("nebula defaults not applied")
	}
}

// applyDefaults must not write through to the caller's values.
func TestApplyDefaults_Copies(t *testing.T) {
	routes := []Route{{Match: "b@.*", Host: "100.64.0.2"}}
	e := &Enrollment{Signers: []gen.Atom{"s@h"}}
	applyDefaults(Options{Routes: routes, Enrollment: e})
	if routes[0].Port != 0 || e.ErgoPort != 0 {
		t.Error("applyDefaults modified the caller's options")
	}
}
