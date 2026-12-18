package cri

import (
	"time"

	"ergo.services/ergo/gen"
)

const (
	// Name is the application name.
	Name gen.Atom = "cri"

	// EventName is the node event the pods actor publishes PodStarted,
	// PodExited, PodRestarting, PodStopped, PodRemoved, RuntimeUp and
	// RuntimeDown to. Subscribe with Monitor.
	EventName gen.Atom = "cri"

	// DefaultEndpoint is containerd's CRI socket. CRI-O listens on
	// unix:///var/run/crio/crio.sock.
	DefaultEndpoint = "unix:///run/containerd/containerd.sock"
	// DefaultNamespace is the namespace the pods are created in.
	DefaultNamespace = "ergo"
	// DefaultLogDir holds the pods' log files, as on a Kubernetes node.
	DefaultLogDir = "/var/log/pods"

	// DefaultStopTimeout is how long a container has to exit after SIGTERM,
	// before it is killed.
	DefaultStopTimeout = 10 * time.Second
	// DefaultRetryInterval is how often the runtime is checked, the first
	// wait before a pod is restarted, and how often container exits are
	// polled when the runtime has no event stream.
	DefaultRetryInterval = 2 * time.Second
	// DefaultMaxBackoff bounds the wait before a pod is restarted, which
	// doubles with each restart from RetryInterval.
	DefaultMaxBackoff = 5 * time.Minute
	// DefaultCallTimeout bounds each call to the runtime, other than pulls.
	DefaultCallTimeout = time.Minute
	// DefaultPullTimeout bounds an image pull.
	DefaultPullTimeout = 10 * time.Minute

	// DefaultRadarInterval is how often the runtime and the pods are
	// reported to radar (Options.Radar).
	DefaultRadarInterval = 2 * time.Second

	// waitTimeout is how long the public functions wait for the actors. Run
	// may pull images first.
	waitTimeout = 15 * time.Minute

	nameSup     gen.Atom = "cri_sup"
	nameRuntime gen.Atom = "cri_runtime"
	namePods    gen.Atom = "cri_pods"
	nameRadar   gen.Atom = "cri_radar"
)

// The labels every sandbox and container the application creates carries.
// After a restart, the application finds its pods by them.
const (
	LabelNode      = "ergo.services/node"
	LabelPod       = "ergo.services/pod"
	LabelContainer = "ergo.services/container"
	LabelManaged   = "ergo.services/managed"
)
