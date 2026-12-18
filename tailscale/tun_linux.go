package tailscale

import (
	"errors"
	"net"
	"net/netip"
	"slices"

	"github.com/tailscale/netlink"
	"github.com/tailscale/wireguard-go/tun"
	"golang.org/x/sys/unix"
)

// The tailnet's address ranges, routed to the tun device.
const (
	tailnetPrefix4 = "100.64.0.0/10"
	tailnetPrefix6 = "fd7a:115c:a1e0::/48"
)

func createTun(name string, mtu int) (tun.Device, error) {
	return tun.CreateTUN(name, mtu)
}

// configureTun puts the node's tailnet addresses on the tun interface and
// routes the tailnet's ranges to it. tsnet leaves a tun device it was given
// unconfigured: that is tailscaled's router's job, which tsnet doesn't run.
func configureTun(name string, addrs []netip.Addr) error {
	link, err := netlink.LinkByName(name)
	if err != nil {
		return err
	}
	for _, a := range addrs {
		bits := 32
		if a.Is6() {
			bits = 128
		}
		addr := &netlink.Addr{IPNet: &net.IPNet{IP: a.AsSlice(), Mask: net.CIDRMask(bits, bits)}}
		if err := netlink.AddrReplace(link, addr); err != nil {
			return err
		}
	}
	if err := netlink.LinkSetUp(link); err != nil {
		return err
	}
	for _, p := range []string{tailnetPrefix4, tailnetPrefix6} {
		prefix := netip.MustParsePrefix(p)
		family := unix.AF_INET
		if prefix.Addr().Is6() {
			family = unix.AF_INET6
		}
		route := &netlink.Route{
			LinkIndex: link.Attrs().Index,
			Dst:       &net.IPNet{IP: prefix.Addr().AsSlice(), Mask: net.CIDRMask(prefix.Bits(), prefix.Addr().BitLen())},
			Family:    family,
		}
		if err := netlink.RouteReplace(route); err != nil {
			return err
		}
	}
	return nil
}

// syncTunRoutes makes the routes to the tun device besides the tailnet's own
// be want, given the ones installed before. It returns those installed now.
func syncTunRoutes(name string, installed, want []netip.Prefix) ([]netip.Prefix, error) {
	link, err := netlink.LinkByName(name)
	if err != nil {
		return installed, err
	}
	route := func(p netip.Prefix) *netlink.Route {
		family := unix.AF_INET
		if p.Addr().Is6() {
			family = unix.AF_INET6
		}
		return &netlink.Route{
			LinkIndex: link.Attrs().Index,
			Dst:       &net.IPNet{IP: p.Addr().AsSlice(), Mask: net.CIDRMask(p.Bits(), p.Addr().BitLen())},
			Family:    family,
		}
	}
	var errs []error
	var now []netip.Prefix
	for _, p := range installed {
		if slices.Contains(want, p) {
			now = append(now, p)
			continue
		}
		if err := netlink.RouteDel(route(p)); err != nil {
			errs = append(errs, err)
			now = append(now, p)
		}
	}
	for _, p := range want {
		if slices.Contains(now, p) {
			continue
		}
		if err := netlink.RouteReplace(route(p)); err != nil {
			errs = append(errs, err)
			continue
		}
		now = append(now, p)
	}
	return now, errors.Join(errs...)
}
