package cri

import (
	"reflect"
	"strings"
	"testing"
)

func TestValidate(t *testing.T) {
	ok := Pod{Name: "web", Containers: []Container{{Name: "nginx", Image: "nginx"}}}
	for name, tc := range map[string]struct {
		change func(o *Options)
		want   string
	}{
		"fine":            {func(o *Options) {}, ""},
		"log dir":         {func(o *Options) { o.LogDir = "logs" }, "not absolute"},
		"images regexp":   {func(o *Options) { o.Images = []string{"("} }, "Images"},
		"manage regexp":   {func(o *Options) { o.ManageFrom = []string{"["} }, "ManageFrom"},
		"pod name":        {func(o *Options) { o.Pods[0].Name = "-web" }, "invalid pod name"},
		"long name":       {func(o *Options) { o.Pods[0].Name = strings.Repeat("a", 64) }, "invalid pod name"},
		"two pods":        {func(o *Options) { o.Pods = append(o.Pods, ok) }, "two pods"},
		"no containers":   {func(o *Options) { o.Pods[0].Containers = nil }, "no containers"},
		"policy":          {func(o *Options) { o.Pods[0].RestartPolicy = "Sometimes" }, "RestartPolicy"},
		"container name":  {func(o *Options) { o.Pods[0].Containers[0].Name = "a b" }, "invalid container name"},
		"two containers":  {func(o *Options) { o.Pods[0].Containers = append(o.Pods[0].Containers, ok.Containers[0]) }, "two containers"},
		"image":           {func(o *Options) { o.Pods[0].Containers[0].Image = "" }, "no Image"},
		"pull":            {func(o *Options) { o.Pods[0].Containers[0].PullPolicy = "Maybe" }, "PullPolicy"},
		"ports with host": {func(o *Options) { o.Pods[0].HostNetwork = true; o.Pods[0].Ports = []Port{{Container: 80}} }, "HostNetwork"},
		"port":            {func(o *Options) { o.Pods[0].Ports = []Port{{Container: 0}} }, "invalid port"},
		"protocol":        {func(o *Options) { o.Pods[0].Ports = []Port{{Container: 80, Protocol: "icmp"}} }, "protocol"},
		"mount path": {func(o *Options) {
			o.Pods[0].Containers[0].Mounts = []Mount{{HostPath: "data", ContainerPath: "/data"}}
		}, "absolute"},
		"propagation": {func(o *Options) {
			o.Pods[0].Containers[0].Mounts = []Mount{{HostPath: "/data", ContainerPath: "/data", Propagation: "shared"}}
		}, "Propagation"},
		"bidirectional": {func(o *Options) {
			o.Pods[0].Containers[0].Mounts = []Mount{{HostPath: "/data", ContainerPath: "/data", Propagation: PropagationBidirectional}}
		}, "privileged"},
		"device": {func(o *Options) {
			o.Pods[0].Containers[0].Devices = []Device{{HostPath: "/dev/fuse", Permissions: "rwx"}}
		}, "Permissions"},
		"resources": {func(o *Options) { o.Pods[0].Containers[0].CPU = -1 }, "negative"},
	} {
		t.Run(name, func(t *testing.T) {
			o := Options{Pods: []Pod{ok}}
			o.Pods[0].Containers = append([]Container(nil), ok.Containers...)
			tc.change(&o)
			err := validate(applyDefaults(o))
			switch {
			case tc.want == "" && err != nil:
				t.Fatal(err)
			case tc.want != "" && (err == nil || strings.Contains(err.Error(), tc.want) == false):
				t.Fatalf("error %v, want one with %q", err, tc.want)
			}
		})
	}
}

func TestDefaults(t *testing.T) {
	o := applyDefaults(Options{Pods: []Pod{{Name: "a", Containers: []Container{{Name: "c", Image: "x",
		Mounts:  []Mount{{HostPath: "/a", ContainerPath: "/a"}},
		Devices: []Device{{HostPath: "/dev/x"}},
	}}, Ports: []Port{{Container: 80, Protocol: "UDP"}}}}})
	if o.Endpoint != DefaultEndpoint || o.Namespace != DefaultNamespace || o.LogDir != DefaultLogDir || o.RetryInterval != DefaultRetryInterval {
		t.Errorf("defaults: %+v", o)
	}
	p := o.Pods[0]
	c := p.Containers[0]
	if p.RestartPolicy != RestartAlways || c.PullPolicy != PullIfNotPresent || c.Mounts[0].Propagation != PropagationPrivate ||
		c.Devices[0].ContainerPath != "/dev/x" || c.Devices[0].Permissions != "rwm" || p.Ports[0].Protocol != "udp" {
		t.Errorf("pod defaults: %+v", p)
	}
	// Empty and nil lists compare equal once defaulted.
	a := Pod{Name: "a", Containers: []Container{{Name: "c", Image: "x", Env: []string{}}}, Labels: map[string]string{}}
	b := Pod{Name: "a", Containers: []Container{{Name: "c", Image: "x"}}}
	if reflect.DeepEqual(a.withDefaults(RestartNever), b.withDefaults(RestartNever)) == false {
		t.Error("empty and nil differ")
	}
	if specHash(a.withDefaults(RestartNever)) != specHash(b.withDefaults(RestartNever)) {
		t.Error("spec hashes differ")
	}
	if hostname(Pod{Name: "My_Pod.1"}) != "my-pod-1" {
		t.Errorf("hostname: %s", hostname(Pod{Name: "My_Pod.1"}))
	}
}

func TestPodContainer(t *testing.T) {
	one := Pod{Name: "p", Containers: []Container{{Name: "a"}}}
	if c, err := one.container(""); err != nil || c.Name != "a" {
		t.Errorf("only container: %v %v", c, err)
	}
	two := Pod{Name: "p", Containers: []Container{{Name: "a"}, {Name: "b"}}}
	if _, err := two.container(""); err == nil || strings.Contains(err.Error(), "a, b") == false {
		t.Errorf("two containers: %v", err)
	}
	if c, err := two.container("b"); err != nil || c.Name != "b" {
		t.Errorf("by name: %v %v", c, err)
	}
	if _, err := two.container("z"); err == nil {
		t.Error("unknown container")
	}
}
