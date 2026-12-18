package cri

import (
	"time"
)

// requestRun asks the pods actor to run a pod. It crosses the wire for
// RunOn.
type requestRun struct {
	Pod Pod
}

// requestStop asks the pods actor to stop a pod, giving its containers
// Timeout to exit after SIGTERM; a negative Timeout means
// Options.StopTimeout.
type requestStop struct {
	Name    string
	Timeout time.Duration
}

// requestRemove asks the pods actor to remove a pod.
type requestRemove struct {
	Name string
}

// requestList asks the pods actor for its pods, or one of them if Name is
// set.
type requestList struct {
	Name string
}

// requestLogs asks for the last Tail lines (0: all) of a container's log.
type requestLogs struct {
	Pod       string
	Container string
	Tail      int
}

// requestPull asks the pods actor to pull an image.
type requestPull struct {
	Image string
}

// requestImages asks for the runtime's images.
type requestImages struct {
	// All is unused today; EDF does not encode a struct without fields.
	All bool
}

// requestExecSync runs a command in a container and waits for it.
type requestExecSync struct {
	Pod       string
	Container string
	Argv      []string
	Timeout   time.Duration
}

// requestRuntime asks the runtime actor how the runtime is.
type requestRuntime struct {
	All bool
}

// Error kinds, so that an error crossing the wire still matches its
// sentinel with errors.Is.
const (
	kindNotFound     = "not_found"
	kindImageRefused = "image_refused"
	kindRuntimeDown  = "runtime_down"
	kindNotAllowed   = "not_allowed"
	kindExists       = "exists"
	kindNotRunning   = "not_running"
)

// reply is the actors' answer. Error carries a failure across the wire, and
// Kind the sentinel it matches.
type reply struct {
	Pods    []PodInfo
	Images  []ImageInfo
	Logs    []LogLine
	Result  Result
	Runtime RuntimeInfo
	Error   string
	Kind    string
}

// streamKind is what requestStream opens.
type streamKind int

const (
	streamExec streamKind = iota
	streamAttach
	streamFollow
)

// requestStream asks the pods actor for a Stream. It never crosses the
// wire: a Stream holds connections and pipes.
type requestStream struct {
	kind      streamKind
	pod       string
	container string
	argv      []string
	options   StreamOptions
}

// streamReply answers requestStream.
type streamReply struct {
	stream *Stream
	err    error
}

// discard closes a stream nobody will get.
func (r streamReply) discard() {
	if r.stream != nil {
		_ = r.stream.Close() // never fails
	}
}

// messageDone hands an actor the result of work it ran in a goroutine; id
// finds what to do with it.
type messageDone struct {
	id     uint64
	result any
}

// networkTypes are the types that cross the wire and must be registered with
// EDF on every node running the application. A struct comes after the types
// it holds.
func networkTypes() []any {
	return []any{
		RestartPolicy(""),
		PullPolicy(""),
		Propagation(""),
		State(""),
		Mount{},
		Device{},
		Port{},
		DNS{},
		Container{},
		Pod{},
		ContainerInfo{},
		PodInfo{},
		ImageInfo{},
		Condition{},
		RuntimeInfo{},
		LogLine{},
		Result{},
		StreamOptions{},
		PodStarted{},
		PodExited{},
		PodRestarting{},
		PodStopped{},
		PodRemoved{},
		RuntimeUp{},
		RuntimeDown{},
		requestRun{},
		requestStop{},
		requestRemove{},
		requestList{},
		requestLogs{},
		requestPull{},
		requestImages{},
		requestExecSync{},
		requestRuntime{},
		reply{},
	}
}
