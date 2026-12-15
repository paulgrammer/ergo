package nebula

import (
	"fmt"
	"strings"

	"gopkg.in/yaml.v3"
)

// config mirrors the subset of Nebula's config.yml this application sets. Building
// a typed value and marshalling it, rather than writing YAML by hand, keeps the
// nesting right and the PEM blocks quoted correctly.
type config struct {
	PKI           configPKI           `yaml:"pki"`
	StaticHostMap map[string][]string `yaml:"static_host_map,omitempty"`
	Lighthouse    configLighthouse    `yaml:"lighthouse"`
	Listen        configListen        `yaml:"listen"`
	Punchy        configPunchy        `yaml:"punchy"`
	Relay         configRelay         `yaml:"relay"`
	Tun           configTun           `yaml:"tun"`
	Firewall      configFirewall      `yaml:"firewall"`
}

type configPKI struct {
	CA   string `yaml:"ca"`
	Cert string `yaml:"cert"`
	Key  string `yaml:"key"`
}

type configLighthouse struct {
	AmLighthouse   bool     `yaml:"am_lighthouse"`
	Hosts          []string `yaml:"hosts,omitempty"`
	AdvertiseAddrs []string `yaml:"advertise_addrs,omitempty"`
}

type configListen struct {
	Host string `yaml:"host"`
	Port int    `yaml:"port"`
}

type configPunchy struct {
	Punch   bool `yaml:"punch"`
	Respond bool `yaml:"respond"`
}

type configRelay struct {
	AmRelay   bool     `yaml:"am_relay"`
	UseRelays bool     `yaml:"use_relays"`
	Relays    []string `yaml:"relays,omitempty"`
}

type configTun struct {
	Disabled bool   `yaml:"disabled"`
	Dev      string `yaml:"dev,omitempty"`
	MTU      int    `yaml:"mtu,omitempty"`
}

type configFirewall struct {
	Outbound []configFirewallRule `yaml:"outbound"`
	Inbound  []configFirewallRule `yaml:"inbound"`
}

type configFirewallRule struct {
	Port   string   `yaml:"port"`
	Proto  string   `yaml:"proto"`
	Host   string   `yaml:"host,omitempty"`
	Group  string   `yaml:"group,omitempty"`
	Groups []string `yaml:"groups,omitempty"`
	CIDR   string   `yaml:"cidr,omitempty"`
}

// pki is the loaded PEM material.
type pki struct {
	ca   []byte
	cert []byte
	key  []byte
}

// render builds the complete Nebula config with the PKI inlined (Nebula takes
// literal PEM under pki.ca/cert/key), so nothing is written to disk.
func render(o Options, p pki) (string, error) {
	c := config{
		PKI: configPKI{
			CA:   string(p.ca),
			Cert: string(p.cert),
			Key:  string(p.key),
		},
		Lighthouse: configLighthouse{AmLighthouse: o.AmLighthouse},
		Listen:     configListen{Host: o.ListenHost, Port: o.ListenPort},
		// Keeps NAT mappings alive and lets members punch through to each other.
		Punchy: configPunchy{Punch: true, Respond: true},
		Relay: configRelay{
			AmRelay:   o.AmRelay,
			UseRelays: o.DisableRelays == false,
		},
		Tun: configTun{
			Disabled: o.TunDisabled,
			Dev:      o.TunDevice,
			MTU:      o.MTU,
		},
		Firewall: configFirewall{
			Outbound: rules(o.Firewall.Outbound),
			Inbound:  rules(o.Firewall.Inbound),
		},
	}

	if o.AmLighthouse {
		c.Lighthouse.AdvertiseAddrs = o.AdvertiseAddrs
	} else {
		// A member pins every lighthouse in static_host_map, to reach it before
		// any discovery, and in lighthouse.hosts, to query it.
		for _, lh := range o.Lighthouses {
			addr := bareAddr(lh.Addr)
			if addr == "" || len(lh.Underlay) == 0 {
				return "", fmt.Errorf("nebula: lighthouse %q needs a Nebula address and an underlay address", lh.Addr)
			}
			if c.StaticHostMap == nil {
				c.StaticHostMap = make(map[string][]string)
			}
			c.StaticHostMap[addr] = append([]string(nil), lh.Underlay...)
			c.Lighthouse.Hosts = append(c.Lighthouse.Hosts, addr)
		}
		c.Lighthouse.AdvertiseAddrs = o.AdvertiseAddrs
	}

	// Nebula ignores use_relays unless the relays are named. Lighthouses are
	// the natural relays (everyone can reach them), so they are the default:
	// two members behind NATs that cannot be punched still reach each other.
	// A direct path always wins when one exists.
	if c.Relay.UseRelays {
		if len(o.Relays) > 0 {
			for _, r := range o.Relays {
				c.Relay.Relays = append(c.Relay.Relays, bareAddr(r))
			}
		} else if o.AmLighthouse == false {
			c.Relay.Relays = append([]string(nil), c.Lighthouse.Hosts...)
		}
	}

	out, err := yaml.Marshal(c)
	if err != nil {
		return "", fmt.Errorf("nebula: render config: %w", err)
	}
	return string(out), nil
}

func rules(in []FirewallRule) []configFirewallRule {
	out := make([]configFirewallRule, 0, len(in))
	for _, r := range in {
		out = append(out, configFirewallRule{
			Port:   r.Port,
			Proto:  r.Proto,
			Host:   r.Host,
			Group:  r.Group,
			Groups: r.Groups,
			CIDR:   r.CIDR,
		})
	}
	return out
}

// bareAddr strips a CIDR suffix, so "100.64.0.1/24" becomes "100.64.0.1".
func bareAddr(addr string) string {
	addr = strings.TrimSpace(addr)
	if i := strings.IndexByte(addr, '/'); i >= 0 {
		return addr[:i]
	}
	return addr
}
