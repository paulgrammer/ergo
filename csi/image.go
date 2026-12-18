package csi

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
	"github.com/paulgrammer/ergo/cri"
)

// A plugin with an Image runs in a pod of the cri application. The plugin
// actor asks cri to run the pod, follows cri's events for it, and probes the
// socket as for any plugin; the pod is removed when the application stops.

// containerName is the name of the plugin's container in its pod.
const containerName = "plugin"

// messageRunPod has the plugin actor ask cri to run the plugin's pod. Run is
// idempotent: the pod running with the same spec is left as it is.
type messageRunPod struct{}

// messagePodRun is the answer of cri.Run, from the podCall process.
type messagePodRun struct {
	err error
}

// pluginPod is the pod a plugin with an Image runs in: privileged, with the
// host's network and processes, sharing the socket's directory, StateDir
// and Paths with the host at the same paths, mounts propagating both ways,
// and the host's /dev.
func pluginPod(o Options, p Plugin) cri.Pod {
	var mounts []cri.Mount
	seen := map[string]bool{}
	for _, dir := range sharedDirs(o, p) {
		if seen[dir] {
			continue
		}
		seen[dir] = true
		mounts = append(mounts, cri.Mount{HostPath: dir, ContainerPath: dir, Propagation: cri.PropagationBidirectional})
	}
	mounts = append(mounts, cri.Mount{HostPath: "/dev", ContainerPath: "/dev", Propagation: cri.PropagationHostToContainer})
	return cri.Pod{
		Name:          podPrefix + p.Name,
		RestartPolicy: cri.RestartAlways,
		HostNetwork:   true,
		HostPID:       true,
		Containers: []cri.Container{{
			Name:       containerName,
			Image:      p.Image,
			Args:       p.Args,
			Env:        p.Env,
			Mounts:     mounts,
			Privileged: true,
		}},
	}
}

// sharedDirs are the host directories a plugin's container shares: the
// socket's directory, StateDir and Paths.
func sharedDirs(o Options, p Plugin) []string {
	dirs := []string{filepath.Dir(p.Endpoint), filepath.Clean(o.StateDir)}
	for _, path := range p.Paths {
		dirs = append(dirs, filepath.Clean(path))
	}
	return dirs
}

// checkTarget refuses a mount target that a plugin run from an Image
// doesn't see: one that isn't under StateDir or one of its Paths.
func checkTarget(o Options, plugin, target string) error {
	p := optionsPlugin(o, plugin)
	if p.Image == "" {
		return nil
	}
	dirs := append([]string{o.StateDir}, p.Paths...)
	for _, dir := range dirs {
		if within(target, dir) {
			return nil
		}
	}
	return fmt.Errorf("csi: plugin %q runs from an image and sees only StateDir and its Paths of the host (%s): %s is under none of them; add a directory holding it to the plugin's Paths",
		p.Name, strings.Join(dirs, ", "), target)
}

// optionsPlugin returns the plugin of the options by name; the zero Plugin
// if there is none.
func optionsPlugin(o Options, name string) Plugin {
	for _, p := range o.Plugins {
		if p.Name == name {
			return p
		}
	}
	return Plugin{}
}

// within reports whether path is inside dir, and isn't dir itself.
func within(path, dir string) bool {
	rel, err := filepath.Rel(filepath.Clean(dir), filepath.Clean(path))
	return err == nil && rel != "." && rel != ".." && strings.HasPrefix(rel, "../") == false
}

// runPod asks cri, through a podCall process, to run the plugin's pod. The
// call can take long, while the image is pulled: the plugin actor goes on
// probing and answering meanwhile.
func (a *pluginActor) runPod() {
	if a.podCalling {
		return
	}
	if a.watching == false {
		if _, err := a.MonitorEvent(cri.Event(a)); err != nil {
			a.Log().Debug("csi: plugin %s: follow the cri events: %s", a.plugin.Name, err)
		} else {
			a.watching = true
		}
	}
	retry := func(err error) {
		a.Log().Warning("csi: plugin %s: run pod %s: %s (retrying in %s)", a.plugin.Name, a.pod.Name, err, a.options.RetryInterval)
		a.later(messageRunPod{}, a.options.RetryInterval)
	}
	// The runtime would refuse to mount a host directory that doesn't
	// exist.
	for _, dir := range sharedDirs(a.options, a.plugin) {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			retry(err)
			return
		}
	}
	if _, err := a.Spawn(factoryPodCall, gen.ProcessOptions{}, a.PID(), a.pod, false); err != nil {
		retry(err)
		return
	}
	a.podCalling = true
}

func (a *pluginActor) podRun(m messagePodRun) {
	a.podCalling = false
	if m.err != nil {
		a.Log().Warning("csi: plugin %s: run pod %s: %s (retrying in %s)", a.plugin.Name, a.pod.Name, m.err, a.options.RetryInterval)
		a.later(messageRunPod{}, a.options.RetryInterval)
		return
	}
	if a.podRunning == false {
		a.podRunning = true
		a.Log().Info("csi: plugin %s: %s runs in pod %s", a.plugin.Name, a.plugin.Image, a.pod.Name)
	}
	if a.watching == false {
		// Run again later, which also tries to follow the events again.
		a.later(messageRunPod{}, a.options.RetryInterval)
	}
	a.later(messageProbe{}, 0)
}

func (a *pluginActor) HandleEvent(message gen.MessageEvent) error {
	switch e := message.Message.(type) {
	case cri.PodStarted:
		if e.Info.Name == a.pod.Name {
			a.later(messageProbe{}, 0)
		}
	case cri.PodExited:
		if e.Name == a.pod.Name {
			a.Log().Warning("csi: plugin %s: its container exited (code %d, %s)", a.plugin.Name, e.Code, e.Reason)
			a.later(messageProbe{}, 0)
		}
	case cri.PodRestarting:
		if e.Name == a.pod.Name {
			a.Log().Info("csi: plugin %s: cri starts it again in %s", a.plugin.Name, e.Backoff)
		}
	case cri.PodStopped:
		a.podGone(e.Name)
	case cri.PodRemoved:
		a.podGone(e.Name)
	case cri.RuntimeUp:
		// The pod may have gone with the runtime.
		a.later(messageRunPod{}, 0)
	}
	return nil
}

// later sends the actor a message after d, at once if d is 0.
func (a *pluginActor) later(message any, d time.Duration) {
	var err error
	if d == 0 {
		err = a.Send(a.PID(), message)
	} else {
		_, err = a.SendAfter(a.PID(), message, d)
	}
	if err != nil {
		a.Log().Debug("csi: plugin %s: send %T: %s", a.plugin.Name, message, err)
	}
}

// podGone runs the plugin's pod again, if it was stopped or removed by
// someone else.
func (a *pluginActor) podGone(name string) {
	if name != a.pod.Name {
		return
	}
	a.podRunning = false
	a.Log().Warning("csi: plugin %s: pod %s was stopped or removed; running it again in %s", a.plugin.Name, a.pod.Name, a.options.RetryInterval)
	a.later(messageRunPod{}, a.options.RetryInterval)
}

// removePod has cri remove the plugin's pod, from a process of its own: the
// plugin actor is terminating, and can't make calls any more.
func (a *pluginActor) removePod() {
	if _, err := a.Node().Spawn(factoryPodCall, gen.ProcessOptions{}, gen.PID{}, a.pod, true); err != nil {
		a.Log().Debug("csi: plugin %s: remove pod %s: %s", a.plugin.Name, a.pod.Name, err)
		return
	}
	a.Log().Info("csi: plugin %s: removing pod %s", a.plugin.Name, a.pod.Name)
}

func factoryPodCall() gen.ProcessBehavior {
	return &podCall{}
}

// podCall makes one call to cri for a plugin's pod, Run or Remove, and
// tells the plugin actor how Run went.
type podCall struct {
	act.Actor
	parent gen.PID
	pod    cri.Pod
	remove bool
}

func (c *podCall) Init(args ...any) error {
	c.parent, c.pod, c.remove = args[0].(gen.PID), args[1].(cri.Pod), args[2].(bool)
	return c.Send(c.PID(), messageRunPod{})
}

func (c *podCall) HandleMessage(from gen.PID, message any) error {
	if c.remove {
		if err := cri.Remove(c, c.pod.Name); err != nil {
			c.Log().Debug("csi: remove pod %s: %s", c.pod.Name, err)
		}
		return gen.TerminateReasonNormal
	}
	_, err := cri.Run(c, c.pod)
	if serr := c.Send(c.parent, messagePodRun{err: err}); serr != nil {
		c.Log().Debug("csi: pod %s: hand the run back: %s", c.pod.Name, serr)
	}
	return gen.TerminateReasonNormal
}
