package cri

import (
	"time"
)

// State is the state of a pod or a container.
type State string

const (
	// StatePending: the pod is being started: its images pulled, its
	// sandbox and containers created.
	StatePending State = "pending"
	// StateCreated: the container is created and not started yet.
	StateCreated State = "created"
	// StateRunning: the container runs; for a pod, one of its containers
	// does.
	StateRunning State = "running"
	// StateRestarting: the container exited and is started again after a
	// backoff; for a pod, none of its containers runs and one is to be
	// restarted, or the pod couldn't be started and is tried again.
	StateRestarting State = "restarting"
	// StateExited: the container exited and won't be restarted; for a pod,
	// all of its containers did.
	StateExited State = "exited"
	// StateStopped: the pod was stopped with Stop. Its containers and logs
	// are kept until Remove.
	StateStopped State = "stopped"
)

// PodInfo describes a pod on a node.
type PodInfo struct {
	Name  string
	State State
	// Spec is the pod as it was asked for, with the defaults filled in.
	Spec Pod
	// SandboxID is the runtime's ID of the pod sandbox.
	SandboxID string
	// IP is the pod's address on the runtime's CNI network; empty with
	// HostNetwork.
	IP         string
	Containers []ContainerInfo
	// Restarts counts the container restarts, of all containers.
	Restarts int
	// Static is set for pods from Options.Pods.
	Static bool
	// Adopted is set for a pod that was running when the application
	// started, and was kept.
	Adopted bool
	// Since is when the pod entered its state.
	Since time.Time
	// Error is why the pod couldn't be started, while it is restarting.
	Error string
}

// ContainerInfo describes a container of a pod.
type ContainerInfo struct {
	Name  string
	Image string
	// ID is the runtime's ID of the container; it changes with each
	// restart.
	ID    string
	State State
	// ExitCode and Reason are those of the last exit.
	ExitCode int
	Reason   string
	Restarts int
	// Backoff is the wait before the next restart, while restarting.
	Backoff    time.Duration
	StartedAt  time.Time
	FinishedAt time.Time
	// LogPath is the container's CRI log file, on the node.
	LogPath string
}

// ImageInfo describes an image the runtime has.
type ImageInfo struct {
	ID      string
	Tags    []string
	Digests []string
	// Size is in bytes.
	Size   int64
	Pinned bool
}

// RuntimeInfo describes the container runtime and its health.
type RuntimeInfo struct {
	Endpoint string
	// Name and Version are the runtime's, like "containerd" and "v2.1.4";
	// APIVersion is the CRI version, like "v1".
	Name       string
	Version    string
	APIVersion string
	// Up is set while the runtime answers and says it is ready.
	Up         bool
	Conditions []Condition
	// Error is why the runtime is down.
	Error string
	// Since is when Up last changed.
	Since time.Time
	// Events is set while the application follows container exits through
	// the runtime's event stream (GetContainerEvents), once an event came
	// through it; otherwise it polls every RetryInterval.
	Events bool
}

// Condition is a runtime status condition, like "RuntimeReady" or
// "NetworkReady".
type Condition struct {
	Type    string
	Status  bool
	Reason  string
	Message string
}

// LogLine is a line a container wrote.
type LogLine struct {
	Time time.Time
	// Stream is "stdout" or "stderr".
	Stream string
	Text   string
}

// Result is what a command run with ExecSync did.
type Result struct {
	Stdout   []byte
	Stderr   []byte
	ExitCode int
}

// StreamOptions are the options of an Exec or an Attach.
type StreamOptions struct {
	// Stdin opens the process's standard input: Stream.Stdin is set.
	Stdin bool
	// TTY gives the process a terminal (Exec only; Attach takes the
	// container's). Its output comes on Stream.Stdout alone.
	TTY bool
	// Rows and Cols are the terminal's first size, with TTY.
	Rows uint16
	Cols uint16
}

// PodStarted is published to EventName when a pod's containers are
// started, and again when a container is restarted.
type PodStarted struct {
	Info PodInfo
}

// PodExited is published to EventName when a container of a pod exits.
type PodExited struct {
	Name      string
	Container string
	Code      int
	// Reason is the runtime's, like "Completed", "Error" or "OOMKilled".
	Reason string
}

// PodRestarting is published to EventName when a container is to be
// started again after Backoff, or a pod that couldn't start is to be tried
// again (Container is empty, Error says why).
type PodRestarting struct {
	Name      string
	Container string
	Backoff   time.Duration
	Restarts  int
	Error     string
}

// PodStopped is published to EventName when a pod is stopped with Stop.
type PodStopped struct {
	Name string
}

// PodRemoved is published to EventName when a pod is removed.
type PodRemoved struct {
	Name string
}

// RuntimeUp is published to EventName when the runtime starts answering.
type RuntimeUp struct {
	Info RuntimeInfo
}

// RuntimeDown is published to EventName when the runtime stops answering,
// or says it isn't ready.
type RuntimeDown struct {
	Info RuntimeInfo
}
