//go:build linux

package nebula

import (
	"bytes"
	"fmt"
	"net/netip"
	"os"

	"github.com/google/nftables"
	"github.com/google/nftables/expr"
)

const (
	ipForward    = "/proc/sys/net/ipv4/ip_forward"
	gatewayTable = "ergo_nebula"
)

// setupGateway makes this host forward Nebula traffic into its unsafe
// networks: IPv4 forwarding on and, with masquerade, an nftables table that
// rewrites the source of that traffic to the host's own address on the way
// out. It replaces the table it set up before, so it is safe to call again
// after a reload.
func setupGateway(networks, unsafe []netip.Prefix, masquerade bool) error {
	if err := enableForwarding(); err != nil {
		return err
	}
	conn, err := nftables.New()
	if err != nil {
		return fmt.Errorf("nebula gateway: nftables: %w", err)
	}
	table := &nftables.Table{Family: nftables.TableFamilyIPv4, Name: gatewayTable}
	// Adding first makes the delete succeed when there is no table yet.
	conn.AddTable(table)
	conn.DelTable(table)
	if masquerade {
		conn.AddTable(table)
		chain := conn.AddChain(&nftables.Chain{
			Name:     "postrouting",
			Table:    table,
			Type:     nftables.ChainTypeNAT,
			Hooknum:  nftables.ChainHookPostrouting,
			Priority: nftables.ChainPriorityNATSource,
		})
		for _, src := range networks {
			for _, dst := range unsafe {
				if src.Addr().Is4() == false || dst.Addr().Is4() == false {
					continue
				}
				// ip saddr <nebula network> ip daddr <unsafe network> masquerade
				exprs := append(matchPrefix(12, src), matchPrefix(16, dst)...)
				conn.AddRule(&nftables.Rule{Table: table, Chain: chain, Exprs: append(exprs, &expr.Masq{})})
			}
		}
	}
	if err := conn.Flush(); err != nil {
		return fmt.Errorf("nebula gateway: masquerade rules: %w", err)
	}
	return nil
}

// teardownGateway removes the nftables table. IPv4 forwarding is left on:
// something else on the host may rely on it.
func teardownGateway() error {
	conn, err := nftables.New()
	if err != nil {
		return fmt.Errorf("nebula gateway: nftables: %w", err)
	}
	table := &nftables.Table{Family: nftables.TableFamilyIPv4, Name: gatewayTable}
	conn.AddTable(table)
	conn.DelTable(table)
	return conn.Flush()
}

func enableForwarding() error {
	if v, err := os.ReadFile(ipForward); err == nil && bytes.Equal(bytes.TrimSpace(v), []byte("1")) {
		return nil
	}
	if err := os.WriteFile(ipForward, []byte("1\n"), 0o644); err != nil {
		return fmt.Errorf("nebula gateway: turn on IPv4 forwarding: %w "+
			"(set the sysctl net.ipv4.ip_forward=1; in Docker, with sysctls)", err)
	}
	return nil
}

// matchPrefix matches the IPv4 address at offset in the network header
// (12: source, 16: destination) against a prefix.
func matchPrefix(offset uint32, p netip.Prefix) []expr.Any {
	p = p.Masked()
	var mask [4]byte
	for i := 0; i < p.Bits(); i++ {
		mask[i/8] |= 0x80 >> (i % 8)
	}
	addr := p.Addr().As4()
	return []expr.Any{
		&expr.Payload{DestRegister: 1, Base: expr.PayloadBaseNetworkHeader, Offset: offset, Len: 4},
		&expr.Bitwise{SourceRegister: 1, DestRegister: 1, Len: 4, Mask: mask[:], Xor: []byte{0, 0, 0, 0}},
		&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: addr[:]},
	}
}
