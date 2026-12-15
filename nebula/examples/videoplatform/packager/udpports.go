package packager

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"syscall"
)

// Live streams arrive over UDP, one port per stream, from a fixed range: the
// one range to open in a firewall - here, the packager's Nebula firewall
// opens it to transcoders only.
//
// Shaka Packager binds the port itself, so the packager can't hand it a
// socket. It finds a free port instead: start at a random port of the range,
// try to bind, move on while the port is in use. Then it releases the socket
// for Shaka and keeps the port reserved for the stream, so two streams never
// get the same port.

var errNoUDPPort = errors.New("no free UDP port in the range")

// PortRange is a range of UDP ports, both ends included.
type PortRange struct {
	Min, Max uint16
}

func (r PortRange) String() string {
	return fmt.Sprintf("%d-%d", r.Min, r.Max)
}

// ParsePortRange parses MIN-MAX, or a single port.
func ParsePortRange(s string) (PortRange, error) {
	lo, hi, ok := strings.Cut(s, "-")
	if ok == false {
		hi = lo
	}
	min, err1 := strconv.ParseUint(lo, 10, 16)
	max, err2 := strconv.ParseUint(hi, 10, 16)
	if err1 != nil || err2 != nil || min == 0 || min > max {
		return PortRange{}, fmt.Errorf("port range %q: want MIN-MAX, 1 to 65535", s)
	}
	return PortRange{Min: uint16(min), Max: uint16(max)}, nil
}

type bindFunc func(port uint16) (*net.UDPConn, error)

// findUDPPort returns a port of the range that is not reserved and that bind
// succeeds on. The socket is closed again before it returns.
func findUDPPort(r PortRange, reserved map[uint16]bool, bind bindFunc) (uint16, error) {
	n := int(r.Max) - int(r.Min) + 1
	port := int(r.Min) + rand.IntN(n)
	for try := 0; try < n; try++ {
		if reserved[uint16(port)] == false {
			c, err := bind(uint16(port))
			if err == nil {
				c.Close()
				return uint16(port), nil
			}
			if errors.Is(err, syscall.EADDRINUSE) == false {
				return 0, err
			}
		}
		port++
		if port > int(r.Max) {
			port = int(r.Min)
		}
	}
	return 0, errNoUDPPort
}

// bindUDP binds a port on one address: the one Shaka will listen on.
func bindUDP(ip netip.Addr) bindFunc {
	return func(port uint16) (*net.UDPConn, error) {
		return net.ListenUDP("udp", net.UDPAddrFromAddrPort(netip.AddrPortFrom(ip, port)))
	}
}
