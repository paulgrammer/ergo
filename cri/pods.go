package cri

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"reflect"
	"slices"
	"time"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

func factoryPods() gen.ProcessBehavior {
	return &podsActor{}
}

// messagePoll has the pods actor look for containers that exited.
type messagePoll struct{}

// messageRestart restarts a container after its backoff. gen tells the pod
// from a later one of the same name.
type messageRestart struct {
	pod       string
	container string
	gen       uint64
}

// messageRetryStart starts a pod from Options.Pods that couldn't start.
type messageRetryStart struct {
	pod string
	gen uint64
}

// messageEvents tells the pods actor whether the runtime's event stream is
// followed.
type messageEvents struct {
	on          bool
	unsupported bool
	err         error
}

type messageStartEvents struct{}

// messageContainerEvent is a container stopping, from the event stream.
type messageContainerEvent struct{}

// messageReconcile tries again to find the pods of an earlier run.
type messageReconcile struct{}

// pod is what the pods actor knows of a pod.
type pod struct {
	spec       Pod
	static     bool
	adopted    bool
	state      State
	since      time.Time
	err        string
	uid        string
	attempt    uint32
	sandboxID  string
	ip         string
	containers []*container // in the spec's order
	restarts   int
	backoff    time.Duration // before starting again a pod that couldn't start
	// gen changes when the pod is started anew, stopped or removed, so the
	// timers set before are ignored.
	gen      uint64
	stopping bool
}

type container struct {
	spec       Container
	id         string
	attempt    uint32
	state      State
	exitCode   int
	reason     string
	restarts   int
	backoff    time.Duration
	startedAt  time.Time
	finishedAt time.Time
}

func newPod(spec Pod, static bool) *pod {
	p := &pod{spec: spec, static: static, state: StatePending, since: time.Now()}
	for _, c := range spec.Containers {
		p.containers = append(p.containers, &container{spec: c, state: StateCreated})
	}
	return p
}

func (p *pod) container(name string) *container {
	for _, c := range p.containers {
		if c.spec.Name == name {
			return c
		}
	}
	return nil
}

// logPath is a container's log file.
func (p *pod) logPath(o Options, c *container) string {
	if p.uid == "" {
		return ""
	}
	return filepath.Join(logDir(o, p.spec.Name, p.uid), containerLogPath(c.spec.Name, c.attempt))
}

// update sets the pod's state from its containers'.
func (p *pod) update() {
	if p.state == StateStopped || p.state == StatePending {
		return
	}
	state := StateExited
	for _, c := range p.containers {
		switch c.state {
		case StateRunning, StateCreated:
			state = StateRunning
		case StateRestarting:
			if state != StateRunning {
				state = StateRestarting
			}
		}
	}
	if state != p.state {
		p.state, p.since = state, time.Now()
	}
}

func (p *pod) info(o Options) PodInfo {
	info := PodInfo{
		Name:      p.spec.Name,
		State:     p.state,
		Spec:      p.spec,
		SandboxID: p.sandboxID,
		IP:        p.ip,
		Restarts:  p.restarts,
		Static:    p.static,
		Adopted:   p.adopted,
		Since:     p.since,
		Error:     p.err,
	}
	for _, c := range p.containers {
		ci := ContainerInfo{
			Name:       c.spec.Name,
			Image:      c.spec.Image,
			ID:         c.id,
			State:      c.state,
			ExitCode:   c.exitCode,
			Reason:     c.reason,
			Restarts:   c.restarts,
			StartedAt:  c.startedAt,
			FinishedAt: c.finishedAt,
			LogPath:    p.logPath(o, c),
		}
		if c.state == StateRestarting {
			ci.Backoff = c.backoff
		}
		info.Containers = append(info.Containers, ci)
	}
	return info
}

// podsActor owns the node's pods: it starts them, restarts their containers
// as their RestartPolicy says, stops and removes them, and answers the
// requests about them. It publishes the node's events. Operations on one
// pod run one at a time, in the order they came; the runtime calls run in
// goroutines.
type podsActor struct {
	act.Actor
	jobs

	options Options
	client  *client
	caller  caller
	token   gen.Ref
	pods    map[string]*pod
	open    map[gen.Ref]openCall

	// checked is set once the runtime actor has checked the runtime, up
	// tells how it is, and reconciled is set once the pods of an earlier
	// run were adopted or removed. Requests wait until then.
	checked    bool
	up         bool
	reconciled bool
	waiting    []func()

	polling    bool
	pollAgain  bool
	pollCancel gen.CancelFunc

	events            bool
	eventsUnsupported bool
	eventsCancel      context.CancelFunc
}

func (a *podsActor) Init(args ...any) error {
	a.options, a.client = args[0].(Options), args[1].(*client)
	a.client.acquire()
	a.caller = caller{client: a.client, options: a.options, node: a.Node().Name()}
	a.jobs = newJobs()
	a.pods = map[string]*pod{}
	a.open = map[gen.Ref]openCall{}
	for _, spec := range a.options.Pods {
		a.pods[spec.Name] = newPod(spec, true)
	}
	token, err := a.RegisterEvent(EventName, gen.EventOptions{})
	if err != nil {
		return err
	}
	a.token = token
	// Restarted with the runtime up already: the runtime actor only tells
	// of changes.
	if info := a.client.getInfo(); info.Error != errNotProbed {
		a.after(messageRuntime{info: info}, 0)
	}
	return nil
}

func (a *podsActor) HandleMessage(from gen.PID, message any) error {
	switch m := message.(type) {
	case messageDone:
		a.done(m)

	case messageRuntime:
		a.runtime(m.info)

	case messagePoll:
		a.poll()

	case messageContainerEvent:
		a.poll()

	case messageRestart:
		a.restartContainer(m)

	case messageRetryStart:
		p, ok := a.pods[m.pod]
		if ok == false || p.gen != m.gen || p.state != StateRestarting {
			return nil
		}
		a.serial(m.pod, func() {
			if a.pods[m.pod] != p || p.gen != m.gen {
				a.release(m.pod)
				return
			}
			a.startPod(p, func(err error) { a.release(m.pod) })
		})

	case messageStartEvents:
		a.startEvents()

	case messageReconcile:
		if a.up {
			a.reconcile()
		}

	case messageEvents:
		a.eventsChanged(m)
	}
	return nil
}

// openCall is a request answered later: when the actor stops, it is
// answered with ErrNotRunning rather than left to time out.
type openCall struct {
	from   gen.PID
	stream bool
}

func (a *podsActor) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	_, stream := request.(requestStream)
	a.open[ref] = openCall{from: from, stream: stream}
	out, err := a.handleCall(from, ref, request)
	if out != nil || err != nil {
		delete(a.open, ref)
	}
	return out, err
}

func (a *podsActor) handleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	local := from.Node == a.Node().Name()
	switch request.(type) {
	case requestRun, requestStop, requestRemove, requestLogs, requestPull, requestExecSync:
		if local == false && allowedNode(a.options.ManageFrom, from.Node) == false {
			return failure(fmt.Errorf("%w: %s may not manage pods on %s", ErrNotAllowed, from.Node, a.Node().Name())), nil
		}
	case requestStream:
		if local == false {
			return streamReply{err: errors.New("cri: streams are local only")}, nil
		}
	}
	answer := func(r any) {
		delete(a.open, ref)
		if err := a.SendResponse(from, ref, r); err != nil {
			a.Log().Debug("cri: answer %s: %s", from, err)
		}
	}
	fail := func(err error) { answer(failure(err)) }

	switch r := request.(type) {
	case requestRun:
		if err := validatePod(r.Pod); err != nil {
			return failure(err), nil
		}
		spec := r.Pod.withDefaults(RestartNever)
		if local == false {
			for _, c := range spec.Containers {
				if allowed(a.options.Images, c.Image) == false {
					return failure(fmt.Errorf("%w: %s may not run %s on %s", ErrImageRefused, from.Node, c.Image, a.Node().Name())), nil
				}
			}
		}
		a.whenReady(fail, func() {
			a.serial(spec.Name, func() { a.run(spec, func(r reply) { answer(r); a.release(spec.Name) }) })
		})
		return nil, nil

	case requestStop:
		name, grace := r.Name, r.Timeout
		a.whenReady(fail, func() {
			a.serial(name, func() { a.stop(name, grace, func(out reply) { answer(out); a.release(name) }) })
		})
		return nil, nil

	case requestRemove:
		name := r.Name
		a.whenReady(fail, func() {
			a.serial(name, func() { a.remove(name, func(err error) { answer(errorReply(err)); a.release(name) }) })
		})
		return nil, nil

	case requestList:
		if r.Name == "" {
			var out []PodInfo
			for _, name := range slices.Sorted(maps.Keys(a.pods)) {
				out = append(out, a.pods[name].info(a.options))
			}
			return reply{Pods: out}, nil
		}
		p, ok := a.pods[r.Name]
		if ok == false {
			return failure(fmt.Errorf("%w: no pod %s on %s", ErrNotFound, r.Name, a.Node().Name())), nil
		}
		return reply{Pods: []PodInfo{p.info(a.options)}}, nil

	case requestLogs:
		p, c, err := a.find(r.Pod, r.Container)
		if err != nil {
			return failure(err), nil
		}
		path := p.logPath(a.options, c)
		if path == "" {
			return failure(fmt.Errorf("%w: container %s of pod %s has not started", ErrNotFound, c.spec.Name, r.Pod)), nil
		}
		a.start(a, func() any {
			lines, err := readLog(path, r.Tail)
			if err != nil {
				return failure(fmt.Errorf("cri: logs of %s/%s: %w", r.Pod, c.spec.Name, err))
			}
			return reply{Logs: lines}
		}, answer)
		return nil, nil

	case requestPull:
		if local == false && allowed(a.options.Images, r.Image) == false {
			return failure(fmt.Errorf("%w: %s may not pull %s on %s", ErrImageRefused, from.Node, r.Image, a.Node().Name())), nil
		}
		a.whenReady(fail, func() {
			c := a.caller
			a.start(a, func() any {
				info, err := c.pull(r.Image)
				if err != nil {
					return failure(err)
				}
				return reply{Images: []ImageInfo{info}}
			}, answer)
		})
		return nil, nil

	case requestImages:
		a.whenReady(fail, func() {
			c := a.caller
			a.start(a, func() any {
				images, err := c.listImages()
				if err != nil {
					return failure(err)
				}
				return reply{Images: images}
			}, answer)
		})
		return nil, nil

	case requestExecSync:
		if len(r.Argv) == 0 {
			return failure(errors.New("cri: ExecSync needs a command")), nil
		}
		a.whenReady(fail, func() {
			_, ctr, err := a.findRunning(r.Pod, r.Container)
			if err != nil {
				fail(err)
				return
			}
			c, id := a.caller, ctr.id
			a.start(a, func() any {
				res, err := c.execSync(id, r.Argv, r.Timeout)
				if err != nil {
					return failure(err)
				}
				return reply{Result: res}
			}, answer)
		})
		return nil, nil

	case requestStream:
		a.stream(r, func(sr streamReply) { answer(sr) })
		return nil, nil

	case requestRuntime:
		return reply{Runtime: a.client.getInfo()}, nil
	}
	return reply{Error: fmt.Sprintf("cri: unknown request %T", request)}, nil
}

// answerOpen answers the requests still open as the actor stops: a
// process that stops can't SendResponse, so it goes through the node's
// core.
func (a *podsActor) answerOpen(reason error) {
	if len(a.open) == 0 {
		return
	}
	core, ok := a.Node().(gen.Core)
	if ok == false {
		return
	}
	err := fmt.Errorf("%w: it stopped (%s)", ErrNotRunning, reason)
	for ref, c := range a.open {
		var out any = failure(err)
		if c.stream {
			out = streamReply{err: err}
		}
		if rerr := core.RouteSendResponse(a.PID(), c.from, gen.MessageOptions{Ref: ref}, out); rerr != nil {
			a.Log().Debug("cri: answer %s as it stops: %s", c.from, rerr)
		}
	}
	a.open = nil
}

func (a *podsActor) Terminate(reason error) {
	a.answerOpen(reason)
	defer func() {
		if err := a.client.release(); err != nil {
			a.Log().Debug("cri: close the runtime connection: %s", err)
		}
	}()
	if a.eventsCancel != nil {
		a.eventsCancel()
	}
	if a.pollCancel != nil {
		a.pollCancel()
	}
	if a.up == false {
		return
	}
	// The pods from Run don't outlive the application. Those from Options
	// keep running, to be adopted when it starts again.
	deadline := time.Now().Add(terminateTimeout)
	c := a.caller
	c.options.CallTimeout = min(c.options.CallTimeout, terminateTimeout/2)
	for _, name := range slices.Sorted(maps.Keys(a.pods)) {
		p := a.pods[name]
		if p.static || p.sandboxID == "" || time.Now().After(deadline) {
			continue
		}
		if err := c.removeSandbox(p.sandboxID, logDir(a.options, name, p.uid), 0); err != nil {
			a.Log().Warning("cri: remove pod %s: %s", name, err)
		}
	}
}

// terminateTimeout bounds the removal of the pods from Run when the
// application stops: the node gives an application 5 seconds.
const terminateTimeout = 4 * time.Second

// after sends the actor a message after d (at once if d is 0).
func (a *podsActor) after(message any, d time.Duration) {
	var err error
	if d > 0 {
		_, err = a.SendAfter(a.PID(), message, d)
	} else {
		err = a.Send(a.PID(), message)
	}
	if err != nil {
		a.Log().Debug("cri: send %T: %s", message, err)
	}
}

func (a *podsActor) publish(event any) {
	if err := a.SendEvent(EventName, a.token, event); err != nil {
		a.Log().Debug("cri: publish %T: %s", event, err)
	}
}

// whenReady runs f once the runtime is up and the pods of an earlier run
// are dealt with, or fails with ErrRuntimeDown if the runtime is down.
func (a *podsActor) whenReady(fail func(error), f func()) {
	if a.checked && a.up == false {
		fail(fmt.Errorf("%w: %s", ErrRuntimeDown, a.client.getInfo().Error))
		return
	}
	if a.reconciled == false {
		a.waiting = append(a.waiting, func() {
			if a.up == false {
				fail(fmt.Errorf("%w: %s", ErrRuntimeDown, a.client.getInfo().Error))
				return
			}
			f()
		})
		return
	}
	f()
}

func (a *podsActor) flushWaiting() {
	waiting := a.waiting
	a.waiting = nil
	for _, f := range waiting {
		f()
	}
}

// runtime handles the runtime coming up or going down.
func (a *podsActor) runtime(info RuntimeInfo) {
	a.checked = true
	if info.Up == a.up && a.reconciled {
		return
	}
	a.up = info.Up
	if info.Up == false {
		a.publish(RuntimeDown{Info: info})
		// Requests waiting for the first reconcile fail.
		a.flushWaiting()
		return
	}
	a.publish(RuntimeUp{Info: info})
	a.startEvents()
	a.reconcile()
}

// find returns a pod and its container; an empty container name means the
// pod's only container.
func (a *podsActor) find(name, containerName string) (*pod, *container, error) {
	p, ok := a.pods[name]
	if ok == false {
		return nil, nil, fmt.Errorf("%w: no pod %s on %s", ErrNotFound, name, a.Node().Name())
	}
	spec, err := p.spec.container(containerName)
	if err != nil {
		return nil, nil, err
	}
	return p, p.container(spec.Name), nil
}

// findRunning is find for a container that must run.
func (a *podsActor) findRunning(name, containerName string) (*pod, *container, error) {
	p, c, err := a.find(name, containerName)
	if err != nil {
		return nil, nil, err
	}
	if c.state != StateRunning || c.id == "" {
		return nil, nil, fmt.Errorf("%w: container %s of pod %s is not running (%s)", ErrNotFound, c.spec.Name, name, c.state)
	}
	return p, c, nil
}

// run runs a pod from Run. It runs under serial(name).
func (a *podsActor) run(spec Pod, finish func(reply)) {
	if p, ok := a.pods[spec.Name]; ok {
		same := reflect.DeepEqual(p.spec, spec)
		switch {
		case p.state == StateExited || p.state == StateStopped:
			a.remove(spec.Name, func(err error) {
				if err != nil {
					finish(failure(err))
					return
				}
				a.runNew(spec, p.static && same, finish)
			})
		case same:
			finish(reply{Pods: []PodInfo{p.info(a.options)}})
		default:
			finish(failure(fmt.Errorf("%w: pod %s runs with another spec; remove it first", ErrExists, spec.Name)))
		}
		return
	}
	a.runNew(spec, false, finish)
}

func (a *podsActor) runNew(spec Pod, static bool, finish func(reply)) {
	p := newPod(spec, static)
	a.pods[spec.Name] = p
	a.startPod(p, func(err error) {
		if err != nil {
			if p.static == false && a.pods[spec.Name] == p {
				delete(a.pods, spec.Name)
			}
			finish(failure(err))
			return
		}
		finish(reply{Pods: []PodInfo{p.info(a.options)}})
	})
}

// startPod starts a pod anew: a new sandbox and new containers. A pod from
// Options that fails is tried again after a backoff. It runs under
// serial(name); then is called once it is done.
func (a *podsActor) startPod(p *pod, then func(error)) {
	p.gen++
	p.state, p.since, p.stopping = StatePending, time.Now(), false
	old, oldLogs := p.sandboxID, ""
	if old != "" {
		oldLogs = logDir(a.options, p.spec.Name, p.uid)
	}
	p.attempt++
	uid, attempt, spec, gen, c := newUID(), p.attempt-1, p.spec, p.gen, a.caller
	a.start(a, func() any {
		if old != "" {
			// A sandbox the containers can't restart in.
			if err := c.removeSandbox(old, oldLogs, 0); err != nil {
				return startResult{err: err}
			}
		}
		return c.startPod(spec, uid, attempt)
	}, func(result any) {
		res := result.(startResult)
		if a.pods[spec.Name] != p || p.gen != gen {
			// Removed meanwhile: what was made goes too.
			if res.err == nil {
				go c.removeSandbox(res.sandboxID, logDir(a.options, spec.Name, uid), 0) //nolint:errcheck // best effort
			}
			then(errors.New("cri: the pod was removed while it started"))
			return
		}
		p.sandboxID, p.uid = "", ""
		if res.err != nil {
			a.Log().Warning("cri: %s", res.err)
			p.err = res.err.Error()
			if p.static {
				a.retryStart(p)
			} else {
				p.state, p.since = StateExited, time.Now()
			}
			then(res.err)
			return
		}
		now := time.Now()
		p.sandboxID, p.uid, p.ip, p.err, p.backoff = res.sandboxID, uid, res.ip, "", 0
		for i, ctr := range p.containers {
			ctr.id, ctr.attempt, ctr.state, ctr.startedAt = res.ids[i], 0, StateRunning, now
			ctr.exitCode, ctr.reason, ctr.finishedAt = 0, "", time.Time{}
		}
		p.state, p.since = StateRunning, now
		a.Log().Info("cri: pod %s started (sandbox %s)", spec.Name, short(res.sandboxID))
		a.publish(PodStarted{Info: p.info(a.options)})
		a.poll()
		then(nil)
	})
}

// retryStart schedules another start of a pod from Options that failed.
func (a *podsActor) retryStart(p *pod) {
	p.backoff = a.nextBackoff(p.backoff, 0)
	p.state, p.since = StateRestarting, time.Now()
	a.after(messageRetryStart{pod: p.spec.Name, gen: p.gen}, p.backoff)
	a.publish(PodRestarting{Name: p.spec.Name, Backoff: p.backoff, Restarts: p.restarts, Error: p.err})
}

// nextBackoff doubles a backoff, from RetryInterval up to MaxBackoff; it
// starts over after a run longer than MaxBackoff.
func (a *podsActor) nextBackoff(previous, ran time.Duration) time.Duration {
	if previous == 0 || ran > a.options.MaxBackoff {
		return a.options.RetryInterval
	}
	return min(2*previous, a.options.MaxBackoff)
}

// stop stops a pod. It runs under serial(name).
func (a *podsActor) stop(name string, grace time.Duration, finish func(reply)) {
	p, ok := a.pods[name]
	if ok == false {
		finish(failure(fmt.Errorf("%w: no pod %s on %s", ErrNotFound, name, a.Node().Name())))
		return
	}
	if p.state == StateStopped {
		finish(reply{Pods: []PodInfo{p.info(a.options)}})
		return
	}
	p.gen++
	p.stopping = true
	var ids []string
	for _, ctr := range p.containers {
		if ctr.id != "" && (ctr.state == StateRunning || ctr.state == StateCreated) {
			ids = append(ids, ctr.id)
		}
	}
	sandboxID, c, gen := p.sandboxID, a.caller, p.gen
	if grace < 0 {
		grace = a.options.StopTimeout
	}
	a.start(a, func() any {
		exits, err := c.stopPod(sandboxID, ids, grace)
		if err != nil {
			return err
		}
		return exits
	}, func(result any) {
		if a.pods[name] != p || p.gen != gen {
			finish(failure(fmt.Errorf("%w: pod %s was removed", ErrNotFound, name)))
			return
		}
		p.stopping = false
		if err, ok := result.(error); ok {
			finish(failure(err))
			return
		}
		exits := result.(map[string]exitInfo)
		for _, ctr := range p.containers {
			if e, ok := exits[ctr.id]; ok {
				ctr.exitCode, ctr.reason, ctr.finishedAt = e.code, e.reason, e.finishedAt
				a.publish(PodExited{Name: name, Container: ctr.spec.Name, Code: e.code, Reason: e.reason})
			}
			if ctr.state != StateExited {
				ctr.state = StateExited
			}
		}
		p.state, p.since = StateStopped, time.Now()
		a.Log().Info("cri: pod %s stopped", name)
		a.publish(PodStopped{Name: name})
		finish(reply{Pods: []PodInfo{p.info(a.options)}})
	})
}

// remove stops and removes a pod. It runs under serial(name).
func (a *podsActor) remove(name string, then func(error)) {
	p, ok := a.pods[name]
	if ok == false {
		then(fmt.Errorf("%w: no pod %s on %s", ErrNotFound, name, a.Node().Name()))
		return
	}
	p.gen++
	p.stopping = true
	sandboxID, logs, c, gen := p.sandboxID, "", a.caller, p.gen
	if p.uid != "" {
		logs = logDir(a.options, name, p.uid)
	}
	stopTimeout := a.options.StopTimeout
	if p.state == StateStopped || p.state == StateExited {
		stopTimeout = 0
	}
	a.start(a, func() any {
		return c.removeSandbox(sandboxID, logs, stopTimeout)
	}, func(result any) {
		if err, _ := result.(error); err != nil {
			if a.pods[name] == p && p.gen == gen {
				p.stopping = false
			}
			then(err)
			return
		}
		if a.pods[name] == p {
			delete(a.pods, name)
		}
		a.Log().Info("cri: pod %s removed", name)
		a.publish(PodRemoved{Name: name})
		then(nil)
	})
}

// poll looks for containers that exited: on a timer, after an event, or
// after a change.
func (a *podsActor) poll() {
	if a.up == false || a.reconciled == false {
		return
	}
	if a.polling {
		a.pollAgain = true
		return
	}
	var ids []string
	for _, p := range a.pods {
		if p.stopping {
			continue
		}
		for _, ctr := range p.containers {
			if ctr.id != "" && ctr.state == StateRunning {
				ids = append(ids, ctr.id)
			}
		}
	}
	if len(ids) == 0 {
		a.schedulePoll()
		return
	}
	a.polling = true
	c := a.caller
	a.start(a, func() any {
		exits, err := c.exits(ids)
		if err != nil {
			return err
		}
		return exits
	}, func(result any) {
		a.polling = false
		if exits, ok := result.([]exitInfo); ok {
			for _, e := range exits {
				a.exited(e)
			}
		} else {
			a.Log().Debug("cri: look for exits: %s", result)
		}
		if a.pollAgain {
			a.pollAgain = false
			a.poll()
			return
		}
		a.schedulePoll()
	})
}

func (a *podsActor) schedulePoll() {
	if a.pollCancel != nil {
		a.pollCancel()
	}
	interval := a.options.RetryInterval
	if a.events {
		// The events tell of exits; this only catches what they missed.
		interval *= 10
	}
	cancel, err := a.SendAfter(a.PID(), messagePoll{}, interval)
	if err != nil {
		a.Log().Debug("cri: schedule a poll: %s", err)
	}
	a.pollCancel = cancel
}

// exited handles a container found exited.
func (a *podsActor) exited(e exitInfo) {
	for _, name := range slices.Sorted(maps.Keys(a.pods)) {
		p := a.pods[name]
		for _, ctr := range p.containers {
			if ctr.id != e.id {
				continue
			}
			if p.stopping || ctr.state != StateRunning {
				return
			}
			ctr.state, ctr.exitCode, ctr.reason, ctr.finishedAt = StateExited, e.code, e.reason, e.finishedAt
			a.Log().Info("cri: pod %s: container %s exited with code %d (%s)", name, ctr.spec.Name, e.code, e.reason)
			a.publish(PodExited{Name: name, Container: ctr.spec.Name, Code: e.code, Reason: e.reason})
			policy := p.spec.RestartPolicy
			if policy == RestartAlways || (policy == RestartOnFailure && e.code != 0) {
				ctr.backoff = a.nextBackoff(ctr.backoff, e.finishedAt.Sub(ctr.startedAt))
				ctr.state = StateRestarting
				a.after(messageRestart{pod: name, container: ctr.spec.Name, gen: p.gen}, ctr.backoff)
				a.publish(PodRestarting{Name: name, Container: ctr.spec.Name, Backoff: ctr.backoff, Restarts: ctr.restarts})
			}
			p.update()
			return
		}
	}
}

// restartContainer starts again a container that exited, in its sandbox;
// if the sandbox is gone, the whole pod starts again.
func (a *podsActor) restartContainer(m messageRestart) {
	p, ok := a.pods[m.pod]
	if ok == false || p.gen != m.gen {
		return
	}
	a.serial(m.pod, func() {
		ctr := p.container(m.container)
		if a.pods[m.pod] != p || p.gen != m.gen || p.stopping || ctr == nil || ctr.state != StateRestarting {
			a.release(m.pod)
			return
		}
		if a.up == false {
			// Tried again once the backoff is over again.
			ctr.backoff = a.nextBackoff(ctr.backoff, 0)
			a.after(m, ctr.backoff)
			a.release(m.pod)
			return
		}
		c, spec, sandboxID, uid, sandboxAttempt, oldID, attempt := a.caller, p.spec, p.sandboxID, p.uid, p.attempt-1, ctr.id, ctr.attempt+1
		a.start(a, func() any {
			return c.restartContainer(sandboxID, uid, sandboxAttempt, spec, ctr.spec, oldID, attempt)
		}, func(result any) {
			res := result.(restartResult)
			if a.pods[m.pod] != p || p.gen != m.gen || p.stopping {
				a.release(m.pod)
				return
			}
			if res.err == nil || res.sandboxGone {
				ctr.restarts++
				p.restarts++
			}
			switch {
			case res.err == nil:
				ctr.id, ctr.attempt, ctr.state, ctr.startedAt = res.id, attempt, StateRunning, time.Now()
				p.update()
				a.Log().Info("cri: pod %s: container %s restarted", m.pod, m.container)
				a.publish(PodStarted{Info: p.info(a.options)})
				a.poll()
				a.release(m.pod)
			case res.sandboxGone:
				a.Log().Info("cri: pod %s: the sandbox is gone; starting the pod again", m.pod)
				a.startPod(p, func(err error) { a.release(m.pod) })
			default:
				a.Log().Warning("cri: pod %s: restart container %s: %s", m.pod, m.container, res.err)
				ctr.backoff = a.nextBackoff(ctr.backoff, 0)
				a.after(m, ctr.backoff)
				a.publish(PodRestarting{Name: m.pod, Container: m.container, Backoff: ctr.backoff, Restarts: ctr.restarts, Error: res.err.Error()})
				a.release(m.pod)
			}
		})
	})
}

// reconcile adopts or removes the pods the runtime has for this node: when
// the application starts, and when the runtime comes back.
func (a *podsActor) reconcile() {
	c := a.caller
	a.start(a, func() any {
		seen, err := c.sandboxes()
		if err != nil {
			return err
		}
		return seen
	}, func(result any) {
		seen, ok := result.([]seenSandbox)
		if ok == false {
			a.Log().Warning("cri: find the pods of an earlier run: %s (trying again in %s)", result, a.options.RetryInterval)
			a.after(messageReconcile{}, a.options.RetryInterval)
			return
		}
		a.adoptOrRemove(seen)
	})
}

func (a *podsActor) adoptOrRemove(seen []seenSandbox) {
	first := a.reconciled == false
	for _, s := range seen {
		p, known := a.pods[s.pod]
		if known && p.sandboxID == s.id {
			continue
		}
		if known && a.running(s.pod) {
			// An operation runs on the pod; it may be making this sandbox.
			continue
		}
		if known && first && a.adopt(p, s) {
			continue
		}
		a.Log().Info("cri: removing sandbox %s of pod %s, left from an earlier run", short(s.id), s.pod)
		s, c := s, a.caller
		logs := ""
		if s.uid != "" && validName(s.pod) {
			logs = logDir(a.options, s.pod, s.uid)
		}
		a.serial(s.pod, func() {
			a.start(a, func() any { return c.removeSandbox(s.id, logs, 0) }, func(result any) {
				if err, _ := result.(error); err != nil {
					a.Log().Warning("cri: remove sandbox %s: %s", short(s.id), err)
				}
				a.release(s.pod)
			})
		})
	}
	if first {
		for _, name := range slices.Sorted(maps.Keys(a.pods)) {
			p := a.pods[name]
			if p.static == false || p.adopted {
				continue
			}
			a.serial(name, func() {
				a.startPod(p, func(err error) { a.release(name) })
			})
		}
	}
	a.reconciled = true
	a.flushWaiting()
	a.poll()
}

// adopt takes over a running sandbox of a pod from Options, as the
// application left it in an earlier run, if the pod's spec is the same and
// all of its containers run.
func (a *podsActor) adopt(p *pod, s seenSandbox) bool {
	if p.static == false || p.sandboxID != "" || p.state != StatePending || s.ready == false || s.spec != specHash(p.spec) {
		return false
	}
	for _, ctr := range p.containers {
		if seen, ok := s.containers[ctr.spec.Name]; ok == false || seen.running == false {
			return false
		}
	}
	now := time.Now()
	p.sandboxID, p.uid, p.attempt, p.adopted = s.id, s.uid, s.attempt+1, true
	for _, ctr := range p.containers {
		seen := s.containers[ctr.spec.Name]
		ctr.id, ctr.attempt, ctr.state, ctr.startedAt = seen.id, seen.attempt, StateRunning, now
	}
	p.state, p.since = StateRunning, now
	c := a.caller
	id := s.id
	a.start(a, func() any {
		ctx, cancel := c.ctx()
		defer cancel()
		st, err := c.client.runtime.PodSandboxStatus(ctx, &runtimeapi.PodSandboxStatusRequest{PodSandboxId: id})
		if err != nil {
			return ""
		}
		return st.GetStatus().GetNetwork().GetIp()
	}, func(result any) {
		if a.pods[p.spec.Name] == p && p.sandboxID == id {
			p.ip, _ = result.(string)
		}
	})
	a.Log().Info("cri: pod %s adopted (sandbox %s)", p.spec.Name, short(s.id))
	a.publish(PodStarted{Info: p.info(a.options)})
	return true
}

// startEvents follows the runtime's container events, if it has them.
func (a *podsActor) startEvents() {
	if a.eventsCancel != nil || a.eventsUnsupported || a.up == false {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	a.eventsCancel = cancel
	go watchEvents(ctx, a.client, a.Node(), a.PID())
}

func (a *podsActor) eventsChanged(m messageEvents) {
	if m.on {
		a.events = true
		a.client.setEvents(true)
		a.schedulePoll()
		return
	}
	a.events = false
	a.client.setEvents(false)
	if a.eventsCancel != nil {
		a.eventsCancel()
		a.eventsCancel = nil
	}
	if m.unsupported {
		a.eventsUnsupported = true
		a.Log().Info("cri: the runtime has no container events; polling every %s", a.options.RetryInterval)
	} else {
		a.Log().Debug("cri: container events: %s", m.err)
		a.after(messageStartEvents{}, a.options.RetryInterval)
	}
	a.poll()
}

// watchEvents follows the runtime's container events until ctx is done,
// telling the pods actor when a container stops.
func watchEvents(ctx context.Context, c *client, node gen.Node, pid gen.PID) {
	send := func(m any) {
		if err := node.Send(pid, m); err != nil {
			node.Log().Debug("cri: container events: %s", err)
		}
	}
	stream, err := c.runtime.GetContainerEvents(ctx, &runtimeapi.GetEventsRequest{})
	if err != nil {
		if ctx.Err() == nil {
			send(messageEvents{unsupported: status.Code(err) == codes.Unimplemented, err: err})
		}
		return
	}
	announced := false
	for {
		ev, err := stream.Recv()
		if err != nil {
			if ctx.Err() == nil {
				send(messageEvents{unsupported: status.Code(err) == codes.Unimplemented, err: err})
			}
			return
		}
		if announced == false {
			announced = true
			send(messageEvents{on: true})
		}
		switch ev.GetContainerEventType() {
		case runtimeapi.ContainerEventType_CONTAINER_STOPPED_EVENT, runtimeapi.ContainerEventType_CONTAINER_DELETED_EVENT:
			send(messageContainerEvent{})
		}
	}
}

// stream opens an Exec, an Attach or a Follow.
func (a *podsActor) stream(r requestStream, answer func(streamReply)) {
	a.whenReady(func(err error) { answer(streamReply{err: err}) }, func() {
		p, ctr, err := a.findRunning(r.pod, r.container)
		if r.kind == streamFollow && err != nil {
			// A container that exited can still be followed: its log is read
			// to the end.
			p, ctr, err = a.find(r.pod, r.container)
			if err == nil && ctr.id == "" {
				err = fmt.Errorf("%w: container %s of pod %s has not started", ErrNotFound, ctr.spec.Name, r.pod)
			}
		}
		if err != nil {
			answer(streamReply{err: err})
			return
		}
		c, id, logPath, tty, stdin := a.caller, ctr.id, p.logPath(a.options, ctr), ctr.spec.TTY, ctr.spec.Stdin
		a.start(a, func() any {
			var s *Stream
			var err error
			switch r.kind {
			case streamExec:
				s, err = c.exec(id, r.argv, r.options)
			case streamAttach:
				o := r.options
				o.TTY = tty
				o.Stdin = o.Stdin && stdin
				s, err = c.attach(id, o)
			case streamFollow:
				s = c.follow(id, logPath)
			}
			return streamReply{stream: s, err: err}
		}, func(result any) { answer(result.(streamReply)) })
	})
}

func errorReply(err error) reply {
	if err != nil {
		return failure(err)
	}
	return reply{}
}

// short shortens a runtime ID for the log.
func short(id string) string {
	if len(id) > 12 {
		return id[:12]
	}
	return id
}
