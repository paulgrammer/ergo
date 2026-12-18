package cni

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

// network sets the node up for its lease: the CNI configuration the
// runtime reads, IPv4 forwarding, the masquerade rule, and the backend
// routing the subnet here. It checks all of it every CheckInterval, and
// tells the lease actor whether the network is ready.
type network struct {
	act.Actor

	options Options
	host    host
	backend backend

	lease      *Lease
	announced  netip.Prefix // what the backend was given
	wrote      bool         // the configuration is ours to remove
	masked     bool         // the masquerade rule is in place
	monitoring bool         // the backend's event
	timer      gen.CancelFunc

	ready  bool
	reason string
	setups uint64
}

func factoryNet() gen.ProcessBehavior {
	return &network{}
}

func (n *network) Init(args ...any) error {
	options, ok := args[0].(Options)
	if ok == false {
		return errNoOptions
	}
	n.options = options
	n.host = hostOf(options)
	n.backend = backendOf(options)
	// A restarted actor gets the lease again.
	return n.Send(nameLease, messageNetStarted{})
}

func (n *network) HandleMessage(from gen.PID, message any) error {
	switch m := message.(type) {
	case messageLease:
		if n.lease != nil && n.lease.Subnet == m.lease.Subnet {
			return nil
		}
		lease := m.lease
		n.lease = &lease
		n.announced = netip.Prefix{}
		n.masked = false // the rule is for the old subnet
		n.setup()
	case messageSetup:
		n.timer = nil
		n.setup()
	case messageCheck:
		n.timer = nil
		n.check()
	case gen.MessageDownEvent:
		// The backend's application stopped.
		n.monitoring = false
		n.announced = netip.Prefix{}
		n.state(false, "the backend stopped: "+m.Reason.Error())
		n.later(messageSetup{}, n.options.RetryInterval)
	}
	return nil
}

// HandleEvent: whatever the backend publishes may change whether it routes
// the subnet.
func (n *network) HandleEvent(message gen.MessageEvent) error {
	if n.lease != nil {
		n.check()
	}
	return nil
}

func (n *network) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	if _, ok := request.(requestInspect); ok {
		return n.HandleInspect(from), nil
	}
	return gen.ErrUnsupported, nil
}

func (n *network) HandleInspect(from gen.PID, item ...string) map[string]string {
	subnet := ""
	if n.lease != nil {
		subnet = n.lease.Subnet.String()
	}
	return map[string]string{
		"subnet":     subnet,
		"conf":       filepath.Join(n.options.ConfDir, ConfFile),
		"bridge":     n.options.Bridge,
		"backend":    string(n.options.Backend),
		"masquerade": strconv.FormatBool(n.masked),
		"ready":      strconv.FormatBool(n.ready),
		"reason":     n.reason,
		"setups":     strconv.FormatUint(n.setups, 10),
	}
}

// Terminate removes what the actor put in place, as far as it can. The
// lease stays: the node keeps its subnet when it comes back.
func (n *network) Terminate(reason error) {
	if n.masked {
		if err := n.host.unmasquerade(); err != nil {
			n.Log().Warning("cni: remove the masquerade rule: %s", err)
		}
	}
	if n.wrote {
		if err := os.Remove(filepath.Join(n.options.ConfDir, ConfFile)); err != nil && errors.Is(err, os.ErrNotExist) == false {
			n.Log().Warning("cni: remove the configuration: %s", err)
		}
	}
}

// setup puts everything in place for the lease, then checks the backend.
func (n *network) setup() {
	if n.lease == nil {
		return
	}
	n.setups++
	if err := n.configure(); err != nil {
		n.state(false, err.Error())
		n.later(messageSetup{}, n.options.RetryInterval)
		return
	}
	if n.announced != n.lease.Subnet {
		if err := n.backend.announce(n, n.lease.Subnet); err != nil {
			n.state(false, err.Error())
			n.later(messageSetup{}, n.options.RetryInterval)
			return
		}
		n.announced = n.lease.Subnet
	}
	if n.monitoring == false {
		if _, err := n.MonitorEvent(n.backend.event(n)); err == nil || errors.Is(err, gen.ErrTaken) {
			n.monitoring = true
		}
	}
	n.check()
}

// configure writes the configuration and sets the host up.
func (n *network) configure() error {
	for _, p := range plugins {
		if _, err := os.Stat(filepath.Join(n.options.BinDir, p)); err != nil {
			return fmt.Errorf("cni: the %s plugin is not in %s: %w", p, n.options.BinDir, err)
		}
	}
	if err := writeConf(n.options, n.lease.Subnet); err != nil {
		return err
	}
	n.wrote = true
	if err := n.host.enableForwarding(); err != nil {
		return err
	}
	if n.options.NoMasquerade == false && n.masked == false {
		if err := n.host.masquerade(n.lease.Subnet, n.options.ClusterCIDR); err != nil {
			return err
		}
		n.masked = true
	}
	return nil
}

// check asks the backend whether it routes the subnet, and keeps the
// configuration in place.
func (n *network) check() {
	if n.lease == nil {
		return
	}
	if err := n.configure(); err != nil {
		n.state(false, err.Error())
		n.later(messageSetup{}, n.options.RetryInterval)
		return
	}
	ok, reason := n.backend.ready(n, n.lease.Subnet)
	if ok {
		n.state(true, "")
		n.later(messageCheck{}, n.options.CheckInterval)
		return
	}
	// Ask again: announcing what the backend already has is harmless, and
	// brings it back if it lost it (a renewal that failed, a restart).
	n.announced = netip.Prefix{}
	n.state(false, reason)
	n.later(messageSetup{}, n.options.RetryInterval)
}

func (n *network) later(message any, after time.Duration) {
	if n.timer != nil {
		n.timer()
	}
	cancel, err := n.SendAfter(n.PID(), message, after)
	if err != nil {
		n.Log().Error("cni: schedule %T: %s", message, err)
		return
	}
	n.timer = cancel
}

func (n *network) state(ready bool, reason string) {
	if ready == n.ready && reason == n.reason {
		return
	}
	switch {
	case ready:
		n.Log().Info("cni: network ready: subnet %s over %s", n.lease.Subnet, n.options.Backend)
	case n.ready:
		n.Log().Warning("cni: network down: %s", reason)
	default:
		n.Log().Info("cni: network not ready: %s", reason)
	}
	n.ready, n.reason = ready, reason
	if err := n.Send(nameLease, messageNetState{ready: ready, reason: reason}); err != nil {
		n.Log().Debug("cni: tell %s: %s", nameLease, err)
	}
}

// conflist is the CNI configuration for a subnet: a bridge whose address is
// the subnet's gateway, host-local addresses from the subnet, and port
// mappings. The bridge plugin doesn't masquerade (the application's own
// rule does, unless NoMasquerade), so traffic to other nodes' pods keeps
// its source.
func conflist(o Options, subnet netip.Prefix) []byte {
	type ipRange struct {
		Subnet  string `json:"subnet"`
		Gateway string `json:"gateway"`
	}
	type route struct {
		Dst string `json:"dst"`
	}
	type ipam struct {
		Type   string      `json:"type"`
		Ranges [][]ipRange `json:"ranges"`
		Routes []route     `json:"routes"`
	}
	type bridge struct {
		Type        string `json:"type"`
		Bridge      string `json:"bridge"`
		IsGateway   bool   `json:"isGateway"`
		IPMasq      bool   `json:"ipMasq"`
		HairpinMode bool   `json:"hairpinMode"`
		MTU         int    `json:"mtu"`
		IPAM        ipam   `json:"ipam"`
	}
	type portmap struct {
		Type         string          `json:"type"`
		Capabilities map[string]bool `json:"capabilities"`
	}
	conf := struct {
		CNIVersion string `json:"cniVersion"`
		Name       string `json:"name"`
		Plugins    []any  `json:"plugins"`
	}{
		CNIVersion: "1.0.0",
		Name:       NetworkName,
		Plugins: []any{
			bridge{
				Type:        "bridge",
				Bridge:      o.Bridge,
				IsGateway:   true,
				IPMasq:      false,
				HairpinMode: true,
				MTU:         o.MTU,
				IPAM: ipam{
					Type:   "host-local",
					Ranges: [][]ipRange{{{Subnet: subnet.Masked().String(), Gateway: gateway(subnet).String()}}},
					Routes: []route{{Dst: "0.0.0.0/0"}},
				},
			},
			portmap{Type: "portmap", Capabilities: map[string]bool{"portMappings": true}},
		},
	}
	b, _ := json.MarshalIndent(conf, "", "  ")
	return append(b, '\n')
}

// writeConf writes the configuration, atomically: the runtime watches the
// directory, and must never read half a file. A file that already says the
// same is left alone.
func writeConf(o Options, subnet netip.Prefix) error {
	b := conflist(o, subnet)
	path := filepath.Join(o.ConfDir, ConfFile)
	if old, err := os.ReadFile(path); err == nil && bytes.Equal(old, b) {
		return nil
	}
	if err := os.MkdirAll(o.ConfDir, 0o755); err != nil {
		return fmt.Errorf("cni: %w", err)
	}
	tmp, err := os.CreateTemp(o.ConfDir, "."+ConfFile+".*")
	if err != nil {
		return fmt.Errorf("cni: write the configuration: %w", err)
	}
	defer os.Remove(tmp.Name()) //nolint:errcheck // gone after the rename
	if _, err := tmp.Write(b); err != nil {
		tmp.Close() //nolint:errcheck // the write failed already
		return fmt.Errorf("cni: write the configuration: %w", err)
	}
	if err := tmp.Chmod(0o644); err != nil {
		tmp.Close() //nolint:errcheck // the chmod failed already
		return fmt.Errorf("cni: write the configuration: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("cni: write the configuration: %w", err)
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return fmt.Errorf("cni: write the configuration: %w", err)
	}
	return nil
}
