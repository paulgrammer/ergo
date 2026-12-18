package cni

import (
	"net/netip"
	"strings"
	"testing"
)

func TestSubnets_Split(t *testing.T) {
	o := applyDefaults(Options{ClusterCIDR: netip.MustParsePrefix("10.244.0.0/16")})
	list := subnets(o)
	if len(list) != 256 {
		t.Fatalf("%d subnets, want 256", len(list))
	}
	for i, want := range map[int]string{0: "10.244.0.0/24", 1: "10.244.1.0/24", 255: "10.244.255.0/24"} {
		if got := list[i].String(); got != want {
			t.Errorf("subnet %d: %s, want %s", i, got, want)
		}
	}
	if g := gateway(list[3]); g.String() != "10.244.3.1" {
		t.Errorf("gateway %s", g)
	}

	// Not aligned in the options: masked first.
	o = applyDefaults(Options{ClusterCIDR: netip.MustParsePrefix("10.1.2.3/28"), SubnetBits: 30})
	list = subnets(o)
	if len(list) != 4 || list[0].String() != "10.1.2.0/30" || list[3].String() != "10.1.2.12/30" {
		t.Errorf("a /28 into /30: %v", list)
	}

	for name, s := range map[string]string{
		"of another size": "10.244.1.0/25",
		"outside":         "10.245.0.0/24",
		"not masked":      "10.244.1.7/24",
	} {
		if err := inCluster(applyDefaults(Options{ClusterCIDR: testCluster}), netip.MustParsePrefix(s)); err == nil {
			t.Errorf("%s: %s accepted", name, s)
		}
	}
}

func TestValidate(t *testing.T) {
	ok := Options{Group: "g", ClusterCIDR: testCluster, Backend: BackendTailscale, newHost: func(Options) host { return &fakeHost{} }}
	if err := validate(applyDefaults(ok)); err != nil {
		t.Fatalf("valid options refused: %s", err)
	}
	for name, c := range map[string]struct {
		change func(o *Options)
		want   string
	}{
		"no group":           {func(o *Options) { o.Group = "" }, "Group"},
		"no cluster":         {func(o *Options) { o.ClusterCIDR = netip.Prefix{} }, "ClusterCIDR"},
		"IPv6 cluster":       {func(o *Options) { o.ClusterCIDR = netip.MustParsePrefix("fd00::/64") }, "IPv4"},
		"subnet too big":     {func(o *Options) { o.SubnetBits = 16 }, "SubnetBits"},
		"subnet too small":   {func(o *Options) { o.SubnetBits = 31 }, "SubnetBits"},
		"too many subnets":   {func(o *Options) { o.ClusterCIDR = netip.MustParsePrefix("10.0.0.0/8"); o.SubnetBits = 28 }, "more than"},
		"no backend":         {func(o *Options) { o.Backend = "" }, "Backend"},
		"unknown backend":    {func(o *Options) { o.Backend = "flannel" }, "unknown Backend"},
		"MTU":                {func(o *Options) { o.MTU = 100 }, "MTU"},
		"bridge name":        {func(o *Options) { o.Bridge = "a-very-long-bridge" }, "bridge"},
		"another OS's host?": {func(o *Options) { o.newHost = nil }, ""},
	} {
		o := ok
		c.change(&o)
		err := validate(applyDefaults(o))
		if c.want == "" {
			// The system's host: refused on anything but Linux.
			if isLinux() == (err != nil) {
				t.Errorf("%s: %v", name, err)
			}
			continue
		}
		if err == nil || strings.Contains(err.Error(), c.want) == false {
			t.Errorf("%s: %v, want an error about %s", name, err, c.want)
		}
	}
}
