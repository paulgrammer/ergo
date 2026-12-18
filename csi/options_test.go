package csi

import (
	"strings"
	"testing"

	"ergo.services/ergo/gen"
)

func TestValidate(t *testing.T) {
	ok := applyDefaults(Options{
		Plugins: []Plugin{{Name: "ebs", Endpoint: "/run/csi/ebs.sock"}},
		Volumes: []Volume{{Name: "db", Plugin: "ebs", Capabilities: []Capability{{AccessMode: SingleNodeWriter, FSType: "ext4"}}}},
	})
	if err := validate(ok); err != nil {
		t.Fatalf("valid options refused: %s", err)
	}
	for _, c := range []struct {
		name   string
		change func(o *Options)
		want   string
	}{
		{"relative state dir", func(o *Options) { o.StateDir = "state" }, "StateDir"},
		{"bad ManageFrom", func(o *Options) { o.ManageFrom = []string{"("} }, "ManageFrom"},
		{"plugin without a name", func(o *Options) { o.Plugins[0].Name = "" }, "invalid plugin name"},
		{"plugin name with a slash", func(o *Options) { o.Plugins[0].Name = "a/b" }, "invalid plugin name"},
		{"relative endpoint", func(o *Options) { o.Plugins[0].Endpoint = "ebs.sock" }, "not an absolute"},
		{"two plugins", func(o *Options) { o.Plugins = append(o.Plugins, o.Plugins[0]) }, "two plugins"},
		{"volumes on a worker", func(o *Options) { o.Controller = "ctl@host" }, "controller node"},
		{"volume without a plugin", func(o *Options) { o.Volumes[0].Plugin = "" }, "no Plugin"},
		{"two volumes", func(o *Options) { o.Volumes = append(o.Volumes, o.Volumes[0]) }, "two volumes"},
		{"capacity range", func(o *Options) { o.Volumes[0].CapacityMin, o.Volumes[0].CapacityMax = 10, 5 }, "capacity"},
		{"access mode", func(o *Options) { o.Volumes[0].Capabilities[0].AccessMode = "anything" }, "access mode"},
		{"block with fs", func(o *Options) { o.Volumes[0].Capabilities[0].Block = true }, "block"},
		{"bad Access", func(o *Options) { o.Volumes[0].Access = &Access{Read: []string{"["}} }, "Access.Read"},
		{"image and command", func(o *Options) {
			o.Plugins[0].Image, o.Plugins[0].Command = "registry.test/ebs:1", []string{"/bin/ebs"}
		}, "both an Image and a Command"},
		{"args without an image", func(o *Options) { o.Plugins[0].Args = []string{"-v"} }, "run from an Image"},
		{"paths without an image", func(o *Options) { o.Plugins[0].Paths = []string{"/mnt"} }, "run from an Image"},
		{"relative path", func(o *Options) { o.Plugins[0].Image, o.Plugins[0].Paths = "registry.test/ebs:1", []string{"mnt"} }, "not absolute"},
		{"image plugin name", func(o *Options) { o.Plugins[0].Image, o.Plugins[0].Name = "registry.test/ebs:1", "ebs:1" }, "letters, digits"},
	} {
		o := ok
		o.Plugins = append([]Plugin(nil), ok.Plugins...)
		o.Volumes = append([]Volume(nil), ok.Volumes...)
		o.Volumes[0].Capabilities = append([]Capability(nil), ok.Volumes[0].Capabilities...)
		c.change(&o)
		err := validate(o)
		if err == nil || strings.Contains(err.Error(), c.want) == false {
			t.Errorf("%s: %v, want an error with %q", c.name, err, c.want)
		}
	}
}

func TestMayClaim(t *testing.T) {
	a := &Access{Read: []string{"^reader@"}, Write: []string{"^writer@"}}
	for _, c := range []struct {
		access   *Access
		node     gen.Atom
		readOnly bool
		want     bool
	}{
		{nil, "anyone@host", false, true},
		{a, "writer@host", false, true},
		{a, "writer@host", true, true},
		{a, "reader@host", true, true},
		{a, "reader@host", false, false},
		{a, "other@host", true, false},
		{&Access{}, "writer@host", true, false},
	} {
		if got := mayClaim(c.access, c.node, c.readOnly); got != c.want {
			t.Errorf("mayClaim(%+v, %s, %t) = %t", c.access, c.node, c.readOnly, got)
		}
	}
}

func TestFits(t *testing.T) {
	w1 := Claim{Node: "w1@host"}
	r1 := Claim{Node: "w1@host", ReadOnly: true}
	r2 := Claim{Node: "w2@host", ReadOnly: true}
	for _, c := range []struct {
		mode     AccessMode
		others   []Claim
		node     gen.Atom
		readOnly bool
		ok       bool
	}{
		{SingleNodeWriter, nil, "w1@host", false, true},
		{SingleNodeWriter, []Claim{w1}, "w1@host", false, true},
		{SingleNodeWriter, []Claim{w1}, "w2@host", true, false},
		{SingleNodeReaderOnly, nil, "w1@host", false, false},
		{SingleNodeReaderOnly, []Claim{r1}, "w1@host", true, true},
		{SingleNodeSingleWriter, []Claim{w1}, "w1@host", false, false},
		{SingleNodeSingleWriter, []Claim{w1}, "w1@host", true, true},
		{SingleNodeMultiWriter, []Claim{w1}, "w1@host", false, true},
		{MultiNodeReaderOnly, []Claim{r1}, "w2@host", true, true},
		{MultiNodeReaderOnly, nil, "w2@host", false, false},
		{MultiNodeSingleWriter, []Claim{r1, r2}, "w3@host", false, true},
		{MultiNodeSingleWriter, []Claim{w1}, "w3@host", false, false},
		{MultiNodeMultiWriter, []Claim{w1, r2}, "w3@host", false, true},
	} {
		err := fits(c.mode, c.others, c.node, c.readOnly)
		if (err == nil) != c.ok {
			t.Errorf("%s, others %+v, %s read-only %t: %v", c.mode, c.others, c.node, c.readOnly, err)
		}
	}
}

func TestReachable(t *testing.T) {
	volume := []map[string]string{{"zone": "a"}, {"zone": "b", "rack": "2"}}
	for _, c := range []struct {
		node map[string]string
		want bool
	}{
		{map[string]string{"zone": "a", "rack": "1"}, true},
		{map[string]string{"zone": "b", "rack": "2"}, true},
		{map[string]string{"zone": "b", "rack": "1"}, false},
		{nil, false},
	} {
		if got := reachable(volume, c.node); got != c.want {
			t.Errorf("reachable(%v) = %t", c.node, got)
		}
	}
	if reachable(nil, nil) == false {
		t.Error("a volume with no topology is reachable everywhere")
	}
}
