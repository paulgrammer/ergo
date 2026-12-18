package cni

import (
	"net/netip"
)

// host is what the network actor changes on the host besides the CNI
// configuration: forwarding and the masquerade rule. The system's is Linux
// only; tests use a fake.
type host interface {
	// enableForwarding turns on IPv4 forwarding.
	enableForwarding() error
	// masquerade makes traffic from the pod subnet to anywhere outside
	// cluster leave with the node's address, replacing the rule it set
	// before.
	masquerade(pods, cluster netip.Prefix) error
	// unmasquerade removes the rule.
	unmasquerade() error
}
