package tailscale

import (
	"net/netip"
	"reflect"
	"strings"
	"testing"

	"ergo.services/ergo/gen"
	"tailscale.com/ipn"
)

// useTun lets Tun options pass validation on any platform: the fake plane
// creates no device.
func useTun(t *testing.T) {
	was := tunSupported
	tunSupported = true
	t.Cleanup(func() { tunSupported = was })
}

// What a start sets on tsnet: accepting routes, the advertised ones and
// NoSNAT, in one EditPrefs; nothing when none is asked for.
func TestRoutes_StartPrefs(t *testing.T) {
	if startPrefs(Options{}, nil) != nil {
		t.Error("preferences set with nothing asked for")
	}
	routes := []netip.Prefix{netip.MustParsePrefix("10.244.1.0/24")}
	got := startPrefs(Options{AcceptRoutes: true, NoSNAT: true}, routes)
	want := &ipn.MaskedPrefs{
		Prefs:              ipn.Prefs{RouteAll: true, AdvertiseRoutes: routes, NoSNAT: true},
		RouteAllSet:        true,
		AdvertiseRoutesSet: true,
		NoSNATSet:          true,
	}
	if reflect.DeepEqual(got, want) == false {
		t.Errorf("prefs\n got %+v\nwant %+v", got, want)
	}
	if p := startPrefs(Options{NoSNAT: true}, nil); p == nil || p.NoSNATSet == false || p.AdvertiseRoutesSet || p.RouteAllSet {
		t.Errorf("NoSNAT alone: %+v", p)
	}
}

func TestRoutes_Validation(t *testing.T) {
	useTun(t)
	route := []netip.Prefix{netip.MustParsePrefix("10.244.1.0/24")}
	if err := validate(applyDefaults(Options{AdvertiseRoutes: route})); err == nil || strings.Contains(err.Error(), "Tun") == false {
		t.Errorf("routes without Tun: %v", err)
	}
	if err := validate(applyDefaults(Options{AdvertiseRoutes: []netip.Prefix{{}}, Tun: true})); err == nil {
		t.Error("an invalid route accepted")
	}
	if err := validate(applyDefaults(Options{AdvertiseRoutes: route, Tun: true, NoSNAT: true})); err != nil {
		t.Errorf("valid routes refused: %s", err)
	}
}

// The options reach the data plane at start; AdvertiseRoutes changes the
// routes at run time, Info shows the approved ones, and MessageUp is
// published again when they change.
func TestRoutes_Advertise(t *testing.T) {
	useTun(t)
	f := newFakePlane()
	o := testOptions(f)
	o.Tun, o.AcceptRoutes, o.NoSNAT = true, true, true
	o.AdvertiseRoutes = []netip.Prefix{netip.MustParsePrefix("10.244.1.0/24")}
	node := startNode(t, o)
	pid, events := spawnProbe(t, node)
	nextUp(t, events)

	f.mu.Lock()
	got := f.options
	f.mu.Unlock()
	if prefs := startPrefs(got, got.AdvertiseRoutes); prefs == nil || prefs.NoSNAT == false || prefs.RouteAll == false ||
		reflect.DeepEqual(prefs.AdvertiseRoutes, o.AdvertiseRoutes) == false {
		t.Errorf("start preferences: %+v", prefs)
	}

	next := []netip.Prefix{netip.MustParsePrefix("10.244.7.0/24")}
	if err, _ := run(t, node, pid, func(p gen.Process) any { return AdvertiseRoutes(p, next) }).(error); err != nil {
		t.Fatalf("AdvertiseRoutes: %s", err)
	}
	f.mu.Lock()
	advertised := f.advertised
	f.mu.Unlock()
	if len(advertised) != 1 || reflect.DeepEqual(advertised[0], next) == false {
		t.Errorf("advertised %v", advertised)
	}
	up := nextOf[MessageUp](t, events)
	for reflect.DeepEqual(up.Info.Routes, []string{"10.244.7.0/24"}) == false {
		up = nextOf[MessageUp](t, events)
	}
	info := run(t, node, pid, func(p gen.Process) any { i, _ := GetInfo(p); return i }).(Info)
	if reflect.DeepEqual(info.Routes, []string{"10.244.7.0/24"}) == false {
		t.Errorf("info routes %v", info.Routes)
	}
	if err, _ := run(t, node, pid, func(p gen.Process) any { return AdvertiseRoutes(p, []netip.Prefix{{}}) }).(error); err == nil {
		t.Error("an invalid route accepted")
	}
}

// Userspace mode can't forward: the helper refuses routes.
func TestRoutes_AdvertiseNeedsTun(t *testing.T) {
	f := newFakePlane()
	node := startNode(t, testOptions(f))
	pid, events := spawnProbe(t, node)
	nextUp(t, events)
	err, _ := run(t, node, pid, func(p gen.Process) any {
		return AdvertiseRoutes(p, []netip.Prefix{netip.MustParsePrefix("10.244.1.0/24")})
	}).(error)
	if err == nil || strings.Contains(err.Error(), "Tun") == false {
		t.Errorf("without Tun: %v", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.advertised) != 0 {
		t.Error("routes reached the data plane")
	}
}
