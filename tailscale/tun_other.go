//go:build !linux

package tailscale

import (
	"errors"
	"net/netip"

	"github.com/tailscale/wireguard-go/tun"
)

var errTunUnsupported = errors.New("tailscale: Tun is supported on Linux only")

func createTun(name string, mtu int) (tun.Device, error) {
	return nil, errTunUnsupported
}

func configureTun(name string, addrs []netip.Addr) error {
	return errTunUnsupported
}
