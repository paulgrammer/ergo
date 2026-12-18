package cri

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"maps"
	"path/filepath"
	"strings"

	"ergo.services/ergo/gen"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

// cpuPeriod is the CFS period CPU limits are given in, as the kubelet does.
const cpuPeriod = 100000

// newUID returns a random pod UID.
func newUID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

// podLabels are the labels of a pod's sandbox: the pod's own, then the
// application's.
func podLabels(node gen.Atom, p Pod) map[string]string {
	labels := maps.Clone(p.Labels)
	if labels == nil {
		labels = map[string]string{}
	}
	labels[LabelNode] = string(node)
	labels[LabelPod] = p.Name
	labels[LabelManaged] = "true"
	return labels
}

// logDir is a pod's log directory, as the kubelet names it.
func logDir(o Options, pod, uid string) string {
	return filepath.Join(o.LogDir, o.Namespace+"_"+pod+"_"+uid)
}

// hostname makes a pod name a valid host name.
func hostname(p Pod) string {
	if p.Hostname != "" {
		return p.Hostname
	}
	h := strings.ToLower(p.Name)
	h = strings.NewReplacer("_", "-", ".", "-").Replace(h)
	return strings.Trim(h, "-")
}

func privilegedPod(p Pod) bool {
	for _, c := range p.Containers {
		if c.Privileged {
			return true
		}
	}
	return false
}

func namespaceOptions(p Pod) *runtimeapi.NamespaceOption {
	ns := &runtimeapi.NamespaceOption{
		Network: runtimeapi.NamespaceMode_POD,
		Pid:     runtimeapi.NamespaceMode_CONTAINER,
		Ipc:     runtimeapi.NamespaceMode_POD,
	}
	if p.HostNetwork {
		ns.Network = runtimeapi.NamespaceMode_NODE
	}
	if p.HostPID {
		ns.Pid = runtimeapi.NamespaceMode_NODE
	}
	if p.HostIPC {
		ns.Ipc = runtimeapi.NamespaceMode_NODE
	}
	return ns
}

// sandboxConfig is the CRI config of a pod's sandbox.
func sandboxConfig(o Options, node gen.Atom, p Pod, uid string, attempt uint32) *runtimeapi.PodSandboxConfig {
	cfg := &runtimeapi.PodSandboxConfig{
		Metadata: &runtimeapi.PodSandboxMetadata{
			Name:      p.Name,
			Uid:       uid,
			Namespace: o.Namespace,
			Attempt:   attempt,
		},
		LogDirectory: logDir(o, p.Name, uid),
		Labels:       podLabels(node, p),
		Linux: &runtimeapi.LinuxPodSandboxConfig{
			SecurityContext: &runtimeapi.LinuxSandboxSecurityContext{
				NamespaceOptions: namespaceOptions(p),
				Privileged:       privilegedPod(p),
			},
		},
	}
	if p.HostNetwork == false {
		cfg.Hostname = hostname(p)
	}
	if d := p.DNS; d != nil {
		cfg.DnsConfig = &runtimeapi.DNSConfig{Servers: d.Servers, Searches: d.Searches, Options: d.Options}
	}
	for _, port := range p.Ports {
		cfg.PortMappings = append(cfg.PortMappings, &runtimeapi.PortMapping{
			Protocol:      protocol(port.Protocol),
			ContainerPort: port.Container,
			HostPort:      port.Host,
			HostIp:        port.HostIP,
		})
	}
	return cfg
}

func protocol(p string) runtimeapi.Protocol {
	switch p {
	case "udp":
		return runtimeapi.Protocol_UDP
	case "sctp":
		return runtimeapi.Protocol_SCTP
	}
	return runtimeapi.Protocol_TCP
}

func propagation(p Propagation) runtimeapi.MountPropagation {
	switch p {
	case PropagationHostToContainer:
		return runtimeapi.MountPropagation_PROPAGATION_HOST_TO_CONTAINER
	case PropagationBidirectional:
		return runtimeapi.MountPropagation_PROPAGATION_BIDIRECTIONAL
	}
	return runtimeapi.MountPropagation_PROPAGATION_PRIVATE
}

// containerLogPath is a container's log file, relative to its pod's log
// directory, as the kubelet names it.
func containerLogPath(name string, attempt uint32) string {
	return filepath.Join(name, fmt.Sprintf("%d.log", attempt))
}

// containerConfig is the CRI config of a container of a pod.
func containerConfig(node gen.Atom, p Pod, c Container, attempt uint32) *runtimeapi.ContainerConfig {
	labels := podLabels(node, p)
	labels[LabelContainer] = c.Name
	cfg := &runtimeapi.ContainerConfig{
		Metadata:   &runtimeapi.ContainerMetadata{Name: c.Name, Attempt: attempt},
		Image:      &runtimeapi.ImageSpec{Image: c.Image, UserSpecifiedImage: c.Image},
		Command:    c.Command,
		Args:       c.Args,
		WorkingDir: c.WorkingDir,
		Labels:     labels,
		LogPath:    containerLogPath(c.Name, attempt),
		Stdin:      c.Stdin,
		StdinOnce:  c.StdinOnce,
		Tty:        c.TTY,
	}
	for _, kv := range c.Env {
		k, v, _ := strings.Cut(kv, "=")
		cfg.Envs = append(cfg.Envs, &runtimeapi.KeyValue{Key: k, Value: []byte(v)})
	}
	for _, m := range c.Mounts {
		cfg.Mounts = append(cfg.Mounts, &runtimeapi.Mount{
			HostPath:      m.HostPath,
			ContainerPath: m.ContainerPath,
			Readonly:      m.ReadOnly,
			Propagation:   propagation(m.Propagation),
		})
	}
	for _, d := range c.Devices {
		cfg.Devices = append(cfg.Devices, &runtimeapi.Device{
			HostPath:      d.HostPath,
			ContainerPath: d.ContainerPath,
			Permissions:   d.Permissions,
		})
	}
	sc := &runtimeapi.LinuxContainerSecurityContext{
		NamespaceOptions: namespaceOptions(p),
		Privileged:       c.Privileged,
	}
	if len(c.Capabilities) > 0 {
		sc.Capabilities = &runtimeapi.Capability{AddCapabilities: c.Capabilities}
	}
	if c.User != nil {
		sc.RunAsUser = &runtimeapi.Int64Value{Value: *c.User}
	}
	linux := &runtimeapi.LinuxContainerConfig{SecurityContext: sc}
	if c.CPU > 0 || c.Memory > 0 {
		r := &runtimeapi.LinuxContainerResources{MemoryLimitInBytes: c.Memory}
		if c.CPU > 0 {
			r.CpuPeriod = cpuPeriod
			r.CpuQuota = int64(c.CPU * cpuPeriod)
			r.CpuShares = max(int64(c.CPU*1024), 2)
		}
		linux.Resources = r
	}
	cfg.Linux = linux
	return cfg
}

// authFor returns the credentials for an image's registry, or nil.
func authFor(o Options, image string) *runtimeapi.AuthConfig {
	host := registryHost(image)
	a, ok := o.Registries[host]
	if ok == false && host == "docker.io" {
		a, ok = o.Registries["index.docker.io"]
	}
	if ok == false {
		return nil
	}
	return &runtimeapi.AuthConfig{
		Username:      a.Username,
		Password:      a.Password,
		ServerAddress: host,
		IdentityToken: a.IdentityToken,
		RegistryToken: a.RegistryToken,
	}
}
