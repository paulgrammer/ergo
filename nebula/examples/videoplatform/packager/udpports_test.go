package packager

import (
	"errors"
	"net"
	"net/netip"
	"testing"
)

var loopback = netip.MustParseAddr("127.0.0.1")

func TestParsePortRange(t *testing.T) {
	for in, want := range map[string]PortRange{"5000-5099": {5000, 5099}, "6000": {6000, 6000}} {
		if got, err := ParsePortRange(in); err != nil || got != want {
			t.Errorf("%q: %v %v", in, got, err)
		}
	}
	for _, in := range []string{"", "0-10", "10-5", "5000-70000", "a-b"} {
		if _, err := ParsePortRange(in); err == nil {
			t.Errorf("%q accepted", in)
		}
	}
}

// Ports in use and ports reserved are skipped; every free port is found.
func TestFindUDPPort(t *testing.T) {
	c, err := net.ListenUDP("udp", &net.UDPAddr{IP: loopback.AsSlice()})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	busy := uint16(c.LocalAddr().(*net.UDPAddr).Port)
	r := PortRange{Min: busy - 1, Max: busy + 1}

	reserved := map[uint16]bool{}
	for range 2 {
		port, err := findUDPPort(r, reserved, bindUDP(loopback))
		if err != nil {
			t.Skipf("neighbouring ports taken on this machine: %s", err)
		}
		if port == busy || reserved[port] {
			t.Fatalf("got %d: busy %d, reserved %v", port, busy, reserved)
		}
		reserved[port] = true
	}
	if _, err := findUDPPort(r, reserved, bindUDP(loopback)); errors.Is(err, errNoUDPPort) == false {
		t.Fatalf("full range: %v", err)
	}
}

// An error other than "in use" stops the search.
func TestFindUDPPortBindError(t *testing.T) {
	boom := errors.New("boom")
	_, err := findUDPPort(PortRange{1000, 1010}, nil, func(uint16) (*net.UDPConn, error) { return nil, boom })
	if errors.Is(err, boom) == false {
		t.Fatal(err)
	}
}
