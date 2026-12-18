package csi

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"time"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/paulgrammer/ergo/cri"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// hub is what the plugin actors share with the controller and node actors:
// each plugin's connection and what is known of it. The actors make their
// plugin calls in goroutines, straight on the connection.
type hub struct {
	mu      sync.RWMutex
	plugins map[string]*pluginState
	// calls counts the plugin calls by method and result, for radar.
	calls map[[2]string]float64
}

type pluginState struct {
	conn *grpc.ClientConn
	info PluginInfo
}

func newHub() *hub {
	return &hub{plugins: map[string]*pluginState{}, calls: map[[2]string]float64{}}
}

func (h *hub) set(conn *grpc.ClientConn, info PluginInfo) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.plugins[info.Name] = &pluginState{conn: conn, info: info}
}

// get returns a plugin's connection and info; ok is false for a plugin the
// node doesn't have.
func (h *hub) get(name string) (*grpc.ClientConn, PluginInfo, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	s, ok := h.plugins[name]
	if ok == false {
		return nil, PluginInfo{}, false
	}
	return s.conn, s.info, true
}

func (h *hub) list() []PluginInfo {
	h.mu.RLock()
	defer h.mu.RUnlock()
	var out []PluginInfo
	for _, name := range slices.Sorted(maps.Keys(h.plugins)) {
		out = append(out, h.plugins[name].info)
	}
	return out
}

// count is a gRPC interceptor counting each plugin call.
func (h *hub) count(ctx context.Context, method string, req, resp any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	err := invoker(ctx, method, req, resp, cc, opts...)
	result := "ok"
	if err != nil {
		result = status.Code(err).String()
	}
	h.mu.Lock()
	h.calls[[2]string{path.Base(method), result}]++
	h.mu.Unlock()
	return err
}

// takeCalls returns the calls counted since the last time, and forgets them.
func (h *hub) takeCalls() map[[2]string]float64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := h.calls
	h.calls = map[[2]string]float64{}
	return out
}

func factoryPlugin() gen.ProcessBehavior {
	return &pluginActor{}
}

// errNotProbed is a plugin's Error until its first probe.
const errNotProbed = "not probed yet"

type messageProbe struct{}

type messageProbed struct {
	// info is set when the plugin was identified on this probe.
	info *PluginInfo
	err  error
}

type messageStartCommand struct{}

type messageCommandExited struct {
	gen uint64
	err error
}

// messagePlugin tells the node actor that a plugin came up or went down, to
// publish it.
type messagePlugin struct {
	info PluginInfo
}

// pluginActor keeps a plugin's connection, starts its Command or has cri
// run its Image if it has one, and probes it.
type pluginActor struct {
	act.Actor

	options Options
	plugin  Plugin
	hub     *hub
	conn    *grpc.ClientConn
	info    PluginInfo
	// identified is set once the plugin's info and capabilities are known;
	// cleared when it goes down, as it may come back as something else.
	identified bool
	probing    bool
	// nextProbe cancels the probe scheduled after the last one, when one is
	// asked for sooner: there is one probe chain.
	nextProbe gen.CancelFunc

	cmdGen    uint64
	cmdCancel context.CancelFunc
	cmdDone   chan struct{}

	// With an Image: the plugin's pod; podCalling while cri is asked to run
	// it; podRunning once it ran; watching while cri's events are followed.
	pod        cri.Pod
	podCalling bool
	podRunning bool
	watching   bool
}

func (a *pluginActor) Init(args ...any) error {
	a.options, a.plugin, a.hub = args[0].(Options), args[1].(Plugin), args[2].(*hub)
	conn, err := grpc.NewClient("unix://"+a.plugin.Endpoint,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(a.hub.count))
	if err != nil {
		return fmt.Errorf("csi: plugin %s: %w", a.plugin.Name, err)
	}
	a.conn = conn
	a.info = PluginInfo{Name: a.plugin.Name, Endpoint: a.plugin.Endpoint, Since: time.Now(), Error: errNotProbed}
	a.hub.set(a.conn, a.info)
	if len(a.plugin.Command) > 0 {
		if err := a.startCommand(); err != nil {
			a.Log().Warning("csi: plugin %s: start %s: %s (retrying in %s)", a.plugin.Name, a.plugin.Command[0], err, a.options.RetryInterval)
			a.SendAfter(a.PID(), messageStartCommand{}, a.options.RetryInterval)
		}
	}
	if a.plugin.Image != "" {
		a.pod = pluginPod(a.options, a.plugin)
		a.later(messageRunPod{}, 0)
	}
	a.Send(a.PID(), messageProbe{})
	return nil
}

func (a *pluginActor) HandleMessage(from gen.PID, message any) error {
	switch m := message.(type) {
	case messageProbe:
		if a.probing {
			return nil
		}
		if a.nextProbe != nil {
			a.nextProbe()
			a.nextProbe = nil
		}
		a.probing = true
		conn, plugin, identify, timeout := a.conn, a.plugin, a.identified == false, a.options.CallTimeout
		node, pid := a.Node(), a.PID()
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			info, err := probePlugin(ctx, conn, plugin, identify)
			if err := node.Send(pid, messageProbed{info: info, err: err}); err != nil {
				node.Log().Debug("csi: plugin %s: hand the probe back: %s", plugin.Name, err)
			}
		}()

	case messageProbed:
		a.probing = false
		a.probed(m)

	case messageRunPod:
		a.runPod()

	case messagePodRun:
		a.podRun(m)

	case gen.MessageDownEvent:
		// The cri application stopped, or restarted its actors.
		a.watching = false
		a.later(messageRunPod{}, a.options.RetryInterval)

	case messageStartCommand:
		if a.cmdCancel != nil {
			return nil
		}
		if err := a.startCommand(); err != nil {
			a.Log().Warning("csi: plugin %s: start %s: %s (retrying in %s)", a.plugin.Name, a.plugin.Command[0], err, a.options.RetryInterval)
			a.SendAfter(a.PID(), messageStartCommand{}, a.options.RetryInterval)
		}

	case messageCommandExited:
		if m.gen != a.cmdGen {
			return nil
		}
		a.cmdCancel = nil
		reason := "exited"
		if m.err != nil {
			reason = m.err.Error()
		}
		a.Log().Warning("csi: plugin %s: command %s, starting it again in %s", a.plugin.Name, reason, a.options.RetryInterval)
		a.SendAfter(a.PID(), messageStartCommand{}, a.options.RetryInterval)
		// Don't wait for the next probe to tell.
		a.Send(a.PID(), messageProbe{})
	}
	return nil
}

func (a *pluginActor) probed(m messageProbed) {
	next := a.options.ProbeInterval
	if m.err != nil {
		a.identified = false
		a.info.Error = m.err.Error()
		down := a.info.Healthy
		if down {
			a.info.Healthy, a.info.Since = false, time.Now()
			a.Log().Warning("csi: plugin %s is down: %s", a.plugin.Name, m.err)
		}
		a.hub.set(a.conn, a.info)
		if down {
			a.notify()
		}
		next = min(next, a.options.RetryInterval)
		a.scheduleProbe(next)
		return
	}
	if m.info != nil {
		healthy, since := a.info.Healthy, a.info.Since
		a.info = *m.info
		a.info.Healthy, a.info.Since = healthy, since
		a.identified = true
	}
	a.info.Error = ""
	up := a.info.Healthy == false
	if up {
		a.info.Healthy, a.info.Since = true, time.Now()
		a.Log().Info("csi: plugin %s is up (%s %s)", a.plugin.Name, a.info.Driver, a.info.VendorVersion)
	}
	// The hub first: the node actor reads it when it hears the plugin is up.
	a.hub.set(a.conn, a.info)
	if up {
		a.notify()
	}
	a.scheduleProbe(next)
}

func (a *pluginActor) scheduleProbe(after time.Duration) {
	cancel, err := a.SendAfter(a.PID(), messageProbe{}, after)
	if err != nil {
		a.Log().Debug("csi: plugin %s: schedule the probe: %s", a.plugin.Name, err)
	}
	a.nextProbe = cancel
}

// notify has the node actor publish the plugin's state.
func (a *pluginActor) notify() {
	if err := a.Send(nameNode, messagePlugin{info: a.info}); err != nil {
		a.Log().Debug("csi: plugin %s: notify: %s", a.plugin.Name, err)
	}
}

func (a *pluginActor) Terminate(reason error) {
	a.info.Healthy, a.info.Error, a.info.Since = false, "stopped", time.Now()
	a.hub.set(nil, a.info)
	// The pod goes with the application; after a crash, the actor started
	// again finds it running.
	if a.plugin.Image != "" && stopping(reason) {
		a.removePod()
	}
	if a.cmdCancel != nil {
		a.cmdCancel()
		select {
		case <-a.cmdDone:
		case <-time.After(15 * time.Second):
		}
	}
	if err := a.conn.Close(); err != nil {
		a.Log().Debug("csi: plugin %s: close: %s", a.plugin.Name, err)
	}
}

// stopping reports whether the actor terminates because it is stopped,
// rather than for an error its supervisor starts it again after.
func stopping(reason error) bool {
	return errors.Is(reason, gen.TerminateReasonNormal) || errors.Is(reason, gen.TerminateReasonShutdown) || errors.Is(reason, gen.TerminateReasonKill)
}

// startCommand runs the plugin's Command; a goroutine waits for it to exit.
func (a *pluginActor) startCommand() error {
	if err := os.MkdirAll(filepath.Dir(a.plugin.Endpoint), 0o755); err != nil {
		return err
	}
	// A socket left by an earlier run would make the plugin fail to listen.
	if err := os.Remove(a.plugin.Endpoint); err != nil && errors.Is(err, os.ErrNotExist) == false {
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	cmd := exec.CommandContext(ctx, a.plugin.Command[0], a.plugin.Command[1:]...)
	cmd.Env = append(os.Environ(), a.plugin.Env...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 10 * time.Second
	if err := cmd.Start(); err != nil {
		cancel()
		return err
	}
	a.cmdGen++
	a.cmdCancel = cancel
	a.cmdDone = make(chan struct{})
	gen, done, node, pid := a.cmdGen, a.cmdDone, a.Node(), a.PID()
	a.Log().Info("csi: plugin %s: started %s (pid %d)", a.plugin.Name, a.plugin.Command[0], cmd.Process.Pid)
	go func() {
		err := cmd.Wait()
		close(done)
		cancel()
		if err := node.Send(pid, messageCommandExited{gen: gen, err: err}); err != nil {
			node.Log().Debug("csi: plugin command exited: %s", err)
		}
	}()
	return nil
}

// probePlugin asks the plugin if it is ready, and first who it is and what
// it can do, if identify is set.
func probePlugin(ctx context.Context, conn *grpc.ClientConn, plugin Plugin, identify bool) (*PluginInfo, error) {
	identity := csi.NewIdentityClient(conn)
	var info *PluginInfo
	if identify {
		var err error
		if info, err = identifyPlugin(ctx, conn, plugin); err != nil {
			return nil, err
		}
	}
	resp, err := identity.Probe(ctx, &csi.ProbeRequest{})
	if err != nil {
		return nil, fmt.Errorf("probe: %w", err)
	}
	if ready := resp.GetReady(); ready != nil && ready.GetValue() == false {
		return nil, errors.New("probe: not ready")
	}
	return info, nil
}

func identifyPlugin(ctx context.Context, conn *grpc.ClientConn, plugin Plugin) (*PluginInfo, error) {
	identity := csi.NewIdentityClient(conn)
	info := &PluginInfo{Name: plugin.Name, Endpoint: plugin.Endpoint}

	pi, err := identity.GetPluginInfo(ctx, &csi.GetPluginInfoRequest{})
	if err != nil {
		return nil, fmt.Errorf("plugin info: %w", err)
	}
	info.Driver, info.VendorVersion = pi.GetName(), pi.GetVendorVersion()

	pc, err := identity.GetPluginCapabilities(ctx, &csi.GetPluginCapabilitiesRequest{})
	if err != nil {
		return nil, fmt.Errorf("plugin capabilities: %w", err)
	}
	for _, c := range pc.GetCapabilities() {
		if c.GetService().GetType() == csi.PluginCapability_Service_CONTROLLER_SERVICE {
			info.Controller = true
		}
	}
	if info.Controller {
		cc, err := csi.NewControllerClient(conn).ControllerGetCapabilities(ctx, &csi.ControllerGetCapabilitiesRequest{})
		if err != nil {
			return nil, fmt.Errorf("controller capabilities: %w", err)
		}
		for _, c := range cc.GetCapabilities() {
			if t := c.GetRpc().GetType(); t != csi.ControllerServiceCapability_RPC_UNKNOWN {
				info.ControllerCapabilities = append(info.ControllerCapabilities, t.String())
			}
		}
	}

	// The node service isn't announced: a plugin that doesn't serve it
	// answers Unimplemented.
	node := csi.NewNodeClient(conn)
	nc, err := node.NodeGetCapabilities(ctx, &csi.NodeGetCapabilitiesRequest{})
	switch {
	case unimplemented(err):
		return info, nil
	case err != nil:
		return nil, fmt.Errorf("node capabilities: %w", err)
	}
	info.Node = true
	for _, c := range nc.GetCapabilities() {
		if t := c.GetRpc().GetType(); t != csi.NodeServiceCapability_RPC_UNKNOWN {
			info.NodeCapabilities = append(info.NodeCapabilities, t.String())
		}
	}
	ni, err := node.NodeGetInfo(ctx, &csi.NodeGetInfoRequest{})
	if err != nil {
		return nil, fmt.Errorf("node info: %w", err)
	}
	info.NodeID, info.MaxVolumes = ni.GetNodeId(), ni.GetMaxVolumesPerNode()
	info.Topology = maps.Clone(ni.GetAccessibleTopology().GetSegments())
	return info, nil
}
