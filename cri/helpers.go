package cri

import (
	"errors"
	"time"

	"ergo.services/ergo/gen"
)

var (
	// ErrNotRunning is returned when the cri application doesn't run on the
	// node asked, or stopped before it answered.
	ErrNotRunning = errors.New("cri: the application is not running")
	// ErrNotFound is returned for a pod or a container the node doesn't
	// have, or one that doesn't run when it must.
	ErrNotFound = errors.New("cri: not found")
	// ErrImageRefused is returned to another node for an image that
	// Options.Images doesn't allow.
	ErrImageRefused = errors.New("cri: image refused")
	// ErrRuntimeDown is returned while the container runtime doesn't
	// answer, or says it isn't ready.
	ErrRuntimeDown = errors.New("cri: the container runtime is down")
	// ErrNotAllowed is returned to another node that Options.ManageFrom
	// doesn't list.
	ErrNotAllowed = errors.New("cri: not allowed")
	// ErrExists is returned by Run for a pod name in use by a pod with
	// another spec.
	ErrExists = errors.New("cri: the pod exists")

	errNoOptions = errors.New("cri: missing options in the application env")
)

var kinds = map[string]error{
	kindNotFound:     ErrNotFound,
	kindImageRefused: ErrImageRefused,
	kindRuntimeDown:  ErrRuntimeDown,
	kindNotAllowed:   ErrNotAllowed,
	kindExists:       ErrExists,
	kindNotRunning:   ErrNotRunning,
}

// Run runs a pod on the local node: it pulls the images it needs, creates
// its sandbox and starts its containers, and returns once they are started.
// Its RestartPolicy defaults to RestartNever. A pod run this way doesn't
// outlive the application: it is removed when the application stops, or
// when it starts again after a crash.
//
// Running a pod again with the same spec returns it as it is, while it
// runs; a pod that exited or was stopped is removed and run anew. A pod of
// the same name with another spec is refused with ErrExists.
func Run(process gen.Process, pod Pod) (PodInfo, error) {
	return RunOn(process, process.Node().Name(), pod)
}

// RunOn runs a pod on another node running the application.
func RunOn(process gen.Process, node gen.Atom, pod Pod) (PodInfo, error) {
	return onePod(process, node, requestRun{Pod: pod})
}

// Stop stops a pod on the local node: each container gets SIGTERM, and
// SIGKILL after Options.StopTimeout. It isn't restarted; its logs are kept
// until Remove.
func Stop(process gen.Process, name string) error {
	return StopOn(process, process.Node().Name(), name)
}

// StopOn stops a pod on another node.
func StopOn(process gen.Process, node gen.Atom, name string) error {
	_, err := call(process, node, namePods, requestStop{Name: name, Timeout: -1})
	return err
}

// StopWithTimeout stops a pod on the local node as Stop does, but gives
// each container timeout to exit after SIGTERM instead of
// Options.StopTimeout. A timeout of 0 (or less) kills the containers with
// SIGKILL at once. The CRI counts whole seconds: a part of one is one.
func StopWithTimeout(process gen.Process, name string, timeout time.Duration) error {
	return StopWithTimeoutOn(process, process.Node().Name(), name, timeout)
}

// StopWithTimeoutOn stops a pod on another node, as StopWithTimeout does.
func StopWithTimeoutOn(process gen.Process, node gen.Atom, name string, timeout time.Duration) error {
	_, err := call(process, node, namePods, requestStop{Name: name, Timeout: max(timeout, 0)})
	return err
}

// Remove stops a pod on the local node, if it runs, and removes it with its
// containers and logs.
func Remove(process gen.Process, name string) error {
	return RemoveOn(process, process.Node().Name(), name)
}

// RemoveOn removes a pod on another node.
func RemoveOn(process gen.Process, node gen.Atom, name string) error {
	_, err := call(process, node, namePods, requestRemove{Name: name})
	return err
}

// List returns the local node's pods.
func List(process gen.Process) ([]PodInfo, error) {
	return ListOn(process, process.Node().Name())
}

// ListOn returns another node's pods.
func ListOn(process gen.Process, node gen.Atom) ([]PodInfo, error) {
	r, err := call(process, node, namePods, requestList{})
	return r.Pods, err
}

// Get returns a pod of the local node.
func Get(process gen.Process, name string) (PodInfo, error) {
	return GetOn(process, process.Node().Name(), name)
}

// GetOn returns a pod of another node.
func GetOn(process gen.Process, node gen.Atom, name string) (PodInfo, error) {
	return onePod(process, node, requestList{Name: name})
}

// Logs returns the last tail lines (0: all) a container of a pod on the
// local node wrote, since it last started. An empty container name means
// the pod's only container.
func Logs(process gen.Process, pod, container string, tail int) ([]LogLine, error) {
	return LogsOn(process, process.Node().Name(), pod, container, tail)
}

// LogsOn returns the log of a container of a pod on another node.
func LogsOn(process gen.Process, node gen.Atom, pod, container string, tail int) ([]LogLine, error) {
	r, err := call(process, node, namePods, requestLogs{Pod: pod, Container: container, Tail: tail})
	return r.Logs, err
}

// Pull pulls an image on the local node, with the credentials in
// Options.Registries for its registry.
func Pull(process gen.Process, image string) (ImageInfo, error) {
	return PullOn(process, process.Node().Name(), image)
}

// PullOn pulls an image on another node.
func PullOn(process gen.Process, node gen.Atom, image string) (ImageInfo, error) {
	r, err := call(process, node, namePods, requestPull{Image: image})
	if err != nil {
		return ImageInfo{}, err
	}
	return r.Images[0], nil
}

// Images returns the images the local node's runtime has.
func Images(process gen.Process) ([]ImageInfo, error) {
	return ImagesOn(process, process.Node().Name())
}

// ImagesOn returns the images another node's runtime has.
func ImagesOn(process gen.Process, node gen.Atom) ([]ImageInfo, error) {
	r, err := call(process, node, namePods, requestImages{})
	return r.Images, err
}

// ExecSync runs argv in a running container of a pod on the local node, and
// returns its output and exit code once it exits. timeout bounds the
// command (0: none). An empty container name means the pod's only
// container. A command that exits with a code other than 0 is no error:
// see Result.ExitCode.
func ExecSync(process gen.Process, pod, container string, argv []string, timeout time.Duration) (Result, error) {
	return ExecSyncOn(process, process.Node().Name(), pod, container, argv, timeout)
}

// ExecSyncOn runs a command in a container on another node.
func ExecSyncOn(process gen.Process, node gen.Atom, pod, container string, argv []string, timeout time.Duration) (Result, error) {
	r, err := call(process, node, namePods, requestExecSync{Pod: pod, Container: container, Argv: argv, Timeout: timeout})
	return r.Result, err
}

// Exec runs argv in a running container of a pod on the local node, and
// streams its input and output. An empty container name means the pod's
// only container. It returns once the runtime has accepted the command;
// a failure to connect comes from Stream.Wait.
//
// The Stream is a Go value: it can't be sent to another node. A process
// that serves other nodes carries the data itself.
func Exec(process gen.Process, pod, container string, argv []string, options StreamOptions) (*Stream, error) {
	if len(argv) == 0 {
		return nil, errors.New("cri: Exec needs a command")
	}
	return stream(process, requestStream{kind: streamExec, pod: pod, container: container, argv: argv, options: options})
}

// Attach connects to the main process of a running container of a pod on
// the local node: its output from now on, and its input if the container
// has Stdin and options.Stdin is set. The terminal is the container's
// (Container.TTY); options.TTY is ignored. Stream.Wait returns the
// container's exit code once it exits.
func Attach(process gen.Process, pod, container string, options StreamOptions) (*Stream, error) {
	return stream(process, requestStream{kind: streamAttach, pod: pod, container: container, options: options})
}

// Follow follows the log file of a container of a pod on the local node,
// from its start: what it writes comes on Stream.Stdout and Stream.Stderr,
// apart, as it writes it. Stream.Wait returns the container's exit code
// once it exits and its log is read. It suits a one-off pod with no input
// and no terminal, and needs no connection to the runtime's streaming
// server.
func Follow(process gen.Process, pod, container string) (*Stream, error) {
	return stream(process, requestStream{kind: streamFollow, pod: pod, container: container})
}

// Runtime returns the local node's container runtime and its health.
func Runtime(process gen.Process) (RuntimeInfo, error) {
	return RuntimeOn(process, process.Node().Name())
}

// RuntimeOn returns another node's container runtime and its health.
func RuntimeOn(process gen.Process, node gen.Atom) (RuntimeInfo, error) {
	r, err := call(process, node, nameRuntime, requestRuntime{})
	return r.Runtime, err
}

// Monitor subscribes the process to the local node's events: PodStarted,
// PodExited, PodRestarting, PodStopped, PodRemoved, RuntimeUp and
// RuntimeDown arrive in HandleEvent. It returns the current pods.
func Monitor(process gen.Process) ([]PodInfo, error) {
	if _, err := process.MonitorEvent(Event(process)); err != nil {
		return nil, err
	}
	return List(process)
}

// Event is the cri event of the process's node, for MonitorEvent and
// LinkEvent.
func Event(process gen.Process) gen.Event {
	return gen.Event{Name: EventName, Node: process.Node().Name()}
}

func onePod(process gen.Process, node gen.Atom, request any) (PodInfo, error) {
	r, err := call(process, node, namePods, request)
	if err != nil {
		return PodInfo{}, err
	}
	return r.Pods[0], nil
}

func stream(process gen.Process, request requestStream) (*Stream, error) {
	v, err := process.CallWithTimeout(gen.ProcessID{Name: namePods, Node: process.Node().Name()}, request, int(waitTimeout.Seconds()))
	if err != nil {
		if errors.Is(err, gen.ErrProcessUnknown) {
			return nil, ErrNotRunning
		}
		return nil, err
	}
	r, ok := v.(streamReply)
	if ok == false {
		return nil, errors.New("cri: unexpected reply")
	}
	return r.stream, r.err
}

func call(process gen.Process, node, name gen.Atom, request any) (reply, error) {
	to := gen.ProcessID{Name: name, Node: node}
	v, err := process.CallWithTimeout(to, request, int(waitTimeout.Seconds()))
	if err != nil {
		if errors.Is(err, gen.ErrProcessUnknown) {
			return reply{}, ErrNotRunning
		}
		return reply{}, err
	}
	r, ok := v.(reply)
	if ok == false {
		return reply{}, errors.New("cri: unexpected reply")
	}
	if r.Error != "" {
		return r, replyError{message: r.Error, kind: kinds[r.Kind]}
	}
	return r, nil
}

// replyError is an error that came in a reply, maybe from another node. It
// matches its sentinel (ErrNotFound, ...) with errors.Is.
type replyError struct {
	message string
	kind    error
}

func (e replyError) Error() string { return e.message }
func (e replyError) Unwrap() error { return e.kind }

// failure turns an error into a reply, keeping its sentinel.
func failure(err error) reply {
	r := reply{Error: err.Error()}
	for kind, sentinel := range kinds {
		if errors.Is(err, sentinel) {
			r.Kind = kind
			break
		}
	}
	return r
}
