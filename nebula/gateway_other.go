//go:build !linux

package nebula

import (
	"errors"
	"net/netip"
)

func setupGateway(networks, unsafe []netip.Prefix, masquerade bool) error {
	return errors.New("nebula gateway: forwarding into unsafe networks needs Linux")
}

func teardownGateway() error { return nil }
