package cri

import (
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"ergo.services/ergo/gen"
)

// Options configures the cri application.
type Options struct {
	// Endpoint is the runtime's CRI socket, as "unix:///path" or a plain
	// path. Default: DefaultEndpoint (containerd). For CRI-O,
	// unix:///var/run/crio/crio.sock.
	Endpoint string

	// Pods are run when the application starts, and kept running according
	// to their RestartPolicy (default Always). A pod still running from an
	// earlier run of the node is adopted rather than started again.
	Pods []Pod

	// Registries are the credentials for pulls, by registry host
	// ("docker.io", "ghcr.io", "registry.example.com:5000").
	Registries map[string]Auth

	// Images are the images other nodes may run and pull here (RunOn,
	// PullOn): regular expressions matched against the image reference,
	// like "^docker.io/library/". Default (nil): any. An empty, non-nil list
	// allows none. Processes on this node may run any image.
	Images []string

	// ManageFrom are the other nodes allowed to run, stop and remove pods,
	// run commands in them, read their logs and pull images on this node:
	// regular expressions matched against the node name, like
	// "^scheduler@". Default (nil): every node that connected. An empty,
	// non-nil list allows none. Listing pods and images is open to every
	// node.
	ManageFrom []string

	// Namespace is the namespace of the pods, in the runtime. Default:
	// DefaultNamespace.
	Namespace string
	// LogDir holds the containers' log files, which Logs and Follow read.
	// The node must see it at the same path as the runtime. Default:
	// DefaultLogDir.
	LogDir string

	// StopTimeout is how long a container has to exit after SIGTERM before
	// it is killed. Default: DefaultStopTimeout.
	StopTimeout time.Duration
	// RetryInterval is how often the runtime is checked, the first wait
	// before a container is restarted, and how often exits are polled when
	// the runtime has no event stream. Default: DefaultRetryInterval.
	RetryInterval time.Duration
	// MaxBackoff bounds the wait before a container is restarted: it
	// doubles with each restart, from RetryInterval, and starts over once
	// the container has run longer than MaxBackoff. Default:
	// DefaultMaxBackoff.
	MaxBackoff time.Duration
	// CallTimeout bounds each call to the runtime, other than pulls.
	// Default: DefaultCallTimeout.
	CallTimeout time.Duration
	// PullTimeout bounds an image pull. Default: DefaultPullTimeout.
	PullTimeout time.Duration

	// Radar reports the runtime and the pods to the radar application
	// (ergo.services/application/radar), which must run on the node too: a
	// readiness signal for the runtime ("cri_runtime") and one per pod in
	// Pods ("cri_<pod>"), and Prometheus metrics. List radar before cri in
	// the node's Applications. Off by default.
	Radar bool
	// RadarInterval is how often they are reported. Default:
	// DefaultRadarInterval.
	RadarInterval time.Duration
}

// Auth is the credentials for a registry, as a Docker config.json holds
// them: a user name and password, or a token.
type Auth struct {
	Username string
	Password string
	// IdentityToken is a refresh token the registry exchanges for an access
	// token.
	IdentityToken string
	// RegistryToken is a bearer token sent to the registry as it is.
	RegistryToken string
}

// RestartPolicy says when a container that exited is started again.
type RestartPolicy string

const (
	// RestartAlways restarts a container whatever its exit code. The default
	// for Options.Pods.
	RestartAlways RestartPolicy = "Always"
	// RestartOnFailure restarts a container that exited with a code other
	// than 0.
	RestartOnFailure RestartPolicy = "OnFailure"
	// RestartNever leaves a container that exited as it is. The default for
	// Run.
	RestartNever RestartPolicy = "Never"
)

// PullPolicy says when a container's image is pulled.
type PullPolicy string

const (
	// PullIfNotPresent pulls the image if the runtime doesn't have it. The
	// default.
	PullIfNotPresent PullPolicy = "IfNotPresent"
	// PullAlways pulls the image every time the container is created.
	PullAlways PullPolicy = "Always"
	// PullNever never pulls: the runtime must have the image.
	PullNever PullPolicy = "Never"
)

// Propagation is how mounts under a bind mount travel between the host and
// the container.
type Propagation string

const (
	// PropagationPrivate: no mounts travel either way. The default.
	PropagationPrivate Propagation = "private"
	// PropagationHostToContainer: mounts made on the host under HostPath
	// show in the container (rslave).
	PropagationHostToContainer Propagation = "host-to-container"
	// PropagationBidirectional: mounts travel both ways (rshared), as a CSI
	// plugin needs for the volumes it mounts. The container must be
	// privileged.
	PropagationBidirectional Propagation = "bidirectional"
)

// Pod is a group of containers sharing a network namespace, as in
// Kubernetes.
type Pod struct {
	// Name identifies the pod on its node: letters, digits, '-', '_' and
	// '.', up to 63 characters.
	Name       string
	Containers []Container
	// RestartPolicy applies to every container. Default: RestartAlways for
	// Options.Pods, RestartNever for Run.
	RestartPolicy RestartPolicy
	// HostNetwork, HostPID and HostIPC share the host's namespaces with the
	// pod, instead of giving it its own. Without HostNetwork, the runtime
	// sets up the pod's network with CNI.
	HostNetwork bool
	HostPID     bool
	HostIPC     bool
	// Hostname is the pod's host name, without HostNetwork. Default: the
	// pod's name, made a valid host name.
	Hostname string
	// Ports maps host ports to container ports, without HostNetwork. The
	// runtime's CNI configuration needs the portmap plugin.
	Ports []Port
	// DNS replaces the pod's resolv.conf. Default: the host's.
	DNS *DNS
	// Labels are added to the sandbox's and the containers' labels.
	Labels map[string]string
}

// Container is a container of a pod.
type Container struct {
	// Name identifies the container in its pod, with the same characters
	// as a pod name.
	Name string
	// Image is the image reference, like "nginx:1.27" or
	// "registry.k8s.io/pause:3.10".
	Image string
	// PullPolicy says when the image is pulled. Default: PullIfNotPresent.
	PullPolicy PullPolicy
	// Command replaces the image's entrypoint, and Args its command.
	Command []string
	Args    []string
	// Env is added to the image's environment, as "KEY=value".
	Env []string
	// WorkingDir replaces the image's working directory.
	WorkingDir string
	Mounts     []Mount
	Devices    []Device
	// Privileged gives the container every capability and the host's
	// devices.
	Privileged bool
	// Capabilities are added to the runtime's default ones, like
	// "NET_ADMIN" or "SYS_ADMIN".
	Capabilities []string
	// User is the user ID the process runs as. Default: the image's.
	User *int64
	// TTY gives the container a terminal, and Stdin keeps its standard
	// input open for Attach.
	TTY   bool
	Stdin bool
	// StdinOnce closes the container's standard input once the first
	// Attach closes its Stream.Stdin, so the process reads EOF, as with
	// `docker run -i`; later attaches get no input. Without it, the input
	// stays open for the next Attach. Needs Stdin.
	StdinOnce bool
	// CPU limits the container to a number of cores (0.5 is half a core).
	// 0: no limit.
	CPU float64
	// Memory limits the container's memory, in bytes. 0: no limit.
	Memory int64
}

// Mount is a host directory or file bind-mounted into a container.
type Mount struct {
	HostPath      string
	ContainerPath string
	ReadOnly      bool
	// Propagation default: PropagationPrivate.
	Propagation Propagation
}

// Device is a host device made available in a container.
type Device struct {
	HostPath      string
	ContainerPath string
	// Permissions are the cgroup permissions: "r", "w", "m" or a mix.
	// Default: "rwm".
	Permissions string
}

// Port maps a host port to a container port.
type Port struct {
	Container int32
	Host      int32
	// Protocol is "tcp" (the default), "udp" or "sctp".
	Protocol string
	// HostIP is the host address to listen on. Default: all.
	HostIP string
}

// DNS is a pod's resolv.conf.
type DNS struct {
	Servers  []string
	Searches []string
	Options  []string
}

func applyDefaults(o Options) Options {
	if o.Endpoint == "" {
		o.Endpoint = DefaultEndpoint
	}
	if o.Namespace == "" {
		o.Namespace = DefaultNamespace
	}
	if o.LogDir == "" {
		o.LogDir = DefaultLogDir
	}
	if o.StopTimeout <= 0 {
		o.StopTimeout = DefaultStopTimeout
	}
	if o.RetryInterval <= 0 {
		o.RetryInterval = DefaultRetryInterval
	}
	if o.MaxBackoff <= 0 {
		o.MaxBackoff = DefaultMaxBackoff
	}
	if o.MaxBackoff < o.RetryInterval {
		o.MaxBackoff = o.RetryInterval
	}
	if o.CallTimeout <= 0 {
		o.CallTimeout = DefaultCallTimeout
	}
	if o.PullTimeout <= 0 {
		o.PullTimeout = DefaultPullTimeout
	}
	if o.RadarInterval <= 0 {
		o.RadarInterval = DefaultRadarInterval
	}
	for i := range o.Pods {
		o.Pods[i] = o.Pods[i].withDefaults(RestartAlways)
	}
	return o
}

func validate(o Options) error {
	if filepath.IsAbs(o.LogDir) == false {
		return fmt.Errorf("cri: LogDir %q is not absolute", o.LogDir)
	}
	if err := validPatterns("Images", o.Images); err != nil {
		return err
	}
	if err := validPatterns("ManageFrom", o.ManageFrom); err != nil {
		return err
	}
	names := make(map[string]bool)
	for _, p := range o.Pods {
		if err := validatePod(p); err != nil {
			return err
		}
		if names[p.Name] {
			return fmt.Errorf("cri: two pods are named %q", p.Name)
		}
		names[p.Name] = true
	}
	return nil
}

var validNameRE = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9_.-]{0,61}[A-Za-z0-9])?$`)

func validName(name string) bool {
	return validNameRE.MatchString(name)
}

func validatePod(p Pod) error {
	if validName(p.Name) == false {
		return fmt.Errorf("cri: invalid pod name %q: letters, digits, '-', '_' and '.', up to 63", p.Name)
	}
	switch p.RestartPolicy {
	case "", RestartAlways, RestartOnFailure, RestartNever:
	default:
		return fmt.Errorf("cri: pod %q: unknown RestartPolicy %q", p.Name, p.RestartPolicy)
	}
	if len(p.Containers) == 0 {
		return fmt.Errorf("cri: pod %q has no containers", p.Name)
	}
	if p.HostNetwork && len(p.Ports) > 0 {
		return fmt.Errorf("cri: pod %q: Ports need the pod's own network; with HostNetwork, the containers listen on the host", p.Name)
	}
	for _, port := range p.Ports {
		if port.Container <= 0 || port.Container > 65535 || port.Host < 0 || port.Host > 65535 {
			return fmt.Errorf("cri: pod %q: invalid port %d:%d", p.Name, port.Host, port.Container)
		}
		switch strings.ToLower(port.Protocol) {
		case "", "tcp", "udp", "sctp":
		default:
			return fmt.Errorf("cri: pod %q: unknown protocol %q", p.Name, port.Protocol)
		}
	}
	names := make(map[string]bool)
	for _, c := range p.Containers {
		if err := validateContainer(c); err != nil {
			return fmt.Errorf("cri: pod %q: %w", p.Name, err)
		}
		if names[c.Name] {
			return fmt.Errorf("cri: pod %q: two containers are named %q", p.Name, c.Name)
		}
		names[c.Name] = true
	}
	return nil
}

func validateContainer(c Container) error {
	if validName(c.Name) == false {
		return fmt.Errorf("invalid container name %q", c.Name)
	}
	if c.Image == "" {
		return fmt.Errorf("container %q has no Image", c.Name)
	}
	switch c.PullPolicy {
	case "", PullIfNotPresent, PullAlways, PullNever:
	default:
		return fmt.Errorf("container %q: unknown PullPolicy %q", c.Name, c.PullPolicy)
	}
	if c.StdinOnce && c.Stdin == false {
		return fmt.Errorf("container %q: StdinOnce needs Stdin", c.Name)
	}
	if c.CPU < 0 || c.Memory < 0 {
		return fmt.Errorf("container %q: negative CPU or Memory", c.Name)
	}
	for _, m := range c.Mounts {
		if filepath.IsAbs(m.HostPath) == false || filepath.IsAbs(m.ContainerPath) == false {
			return fmt.Errorf("container %q: mount %q at %q: both paths must be absolute", c.Name, m.HostPath, m.ContainerPath)
		}
		switch m.Propagation {
		case "", PropagationPrivate, PropagationHostToContainer:
		case PropagationBidirectional:
			if c.Privileged == false {
				return fmt.Errorf("container %q: mount %q is bidirectional, which needs a privileged container", c.Name, m.ContainerPath)
			}
		default:
			return fmt.Errorf("container %q: mount %q: unknown Propagation %q", c.Name, m.ContainerPath, m.Propagation)
		}
	}
	for _, d := range c.Devices {
		if filepath.IsAbs(d.HostPath) == false {
			return fmt.Errorf("container %q: device %q is not an absolute path", c.Name, d.HostPath)
		}
		if strings.Trim(d.Permissions, "rwm") != "" {
			return fmt.Errorf("container %q: device %q: Permissions %q are not a mix of r, w and m", c.Name, d.HostPath, d.Permissions)
		}
	}
	return nil
}

// withDefaults fills in what a pod leaves out; policy is the default
// restart policy. Empty lists and maps become nil, so two specs compare
// equal however they were built or sent.
func (p Pod) withDefaults(policy RestartPolicy) Pod {
	if p.RestartPolicy == "" {
		p.RestartPolicy = policy
	}
	var containers []Container
	for _, c := range p.Containers {
		if c.PullPolicy == "" {
			c.PullPolicy = PullIfNotPresent
		}
		var mounts []Mount
		for _, m := range c.Mounts {
			if m.Propagation == "" {
				m.Propagation = PropagationPrivate
			}
			mounts = append(mounts, m)
		}
		c.Mounts = mounts
		var devices []Device
		for _, d := range c.Devices {
			if d.Permissions == "" {
				d.Permissions = "rwm"
			}
			if d.ContainerPath == "" {
				d.ContainerPath = d.HostPath
			}
			devices = append(devices, d)
		}
		c.Devices = devices
		c.Command, c.Args, c.Env, c.Capabilities = nilIfEmpty(c.Command), nilIfEmpty(c.Args), nilIfEmpty(c.Env), nilIfEmpty(c.Capabilities)
		containers = append(containers, c)
	}
	p.Containers = containers
	var ports []Port
	for _, port := range p.Ports {
		port.Protocol = strings.ToLower(port.Protocol)
		if port.Protocol == "" {
			port.Protocol = "tcp"
		}
		ports = append(ports, port)
	}
	p.Ports = ports
	if len(p.Labels) == 0 {
		p.Labels = nil
	}
	if d := p.DNS; d != nil {
		p.DNS = &DNS{Servers: nilIfEmpty(d.Servers), Searches: nilIfEmpty(d.Searches), Options: nilIfEmpty(d.Options)}
	}
	return p
}

func nilIfEmpty(s []string) []string {
	if len(s) == 0 {
		return nil
	}
	return s
}

// container returns the pod's container by name, or its only container
// for an empty name.
func (p Pod) container(name string) (Container, error) {
	if name == "" {
		if len(p.Containers) == 1 {
			return p.Containers[0], nil
		}
		names := make([]string, len(p.Containers))
		for i, c := range p.Containers {
			names[i] = c.Name
		}
		return Container{}, fmt.Errorf("%w: pod %s has %d containers (%s): name one", ErrNotFound, p.Name, len(names), strings.Join(names, ", "))
	}
	for _, c := range p.Containers {
		if c.Name == name {
			return c, nil
		}
	}
	return Container{}, fmt.Errorf("%w: pod %s has no container %q", ErrNotFound, p.Name, name)
}

func validPatterns(field string, patterns []string) error {
	for _, p := range patterns {
		if _, err := regexp.Compile(p); err != nil {
			return fmt.Errorf("cri: %s: %w", field, err)
		}
	}
	return nil
}

// allowed reports whether s matches one of patterns. A nil list allows
// everything.
func allowed(patterns []string, s string) bool {
	if patterns == nil {
		return true
	}
	for _, p := range patterns {
		if ok, _ := regexp.MatchString(p, s); ok {
			return true
		}
	}
	return false
}

func allowedNode(patterns []string, node gen.Atom) bool {
	return allowed(patterns, string(node))
}

// registryHost returns the registry an image reference is pulled from, as
// Docker reads it: the first path element if it looks like a host,
// docker.io otherwise.
func registryHost(image string) string {
	first, _, found := strings.Cut(image, "/")
	if found == false {
		return "docker.io"
	}
	if strings.ContainsAny(first, ".:") || first == "localhost" {
		if first == "index.docker.io" || first == "registry-1.docker.io" {
			return "docker.io"
		}
		return first
	}
	return "docker.io"
}
