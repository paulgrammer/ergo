//go:build linux

package cni

import (
	"bytes"
	"fmt"
	"net/netip"
	"os"

	"github.com/google/nftables"
	"github.com/google/nftables/expr"
)

const (
	ipForward = "/proc/sys/net/ipv4/ip_forward"
	// natTable is the nftables table of the masquerade rule, the
	// application's own: it is replaced whole, and removed on stop.
	natTable = "ergo_cni"
)

type systemHost struct{}

func newSystemHost(Options) host {
	return systemHost{}
}

func (systemHost) enableForwarding() error {
	if v, err := os.ReadFile(ipForward); err == nil && bytes.Equal(bytes.TrimSpace(v), []byte("1")) {
		return nil
	}
	if err := os.WriteFile(ipForward, []byte("1\n"), 0o644); err != nil {
		return fmt.Errorf("cni: turn on IPv4 forwarding: %w "+
			"(set the sysctl net.ipv4.ip_forward=1; in Docker, with sysctls)", err)
	}
	return nil
}

// masquerade replaces the table with one rule:
//
//	ip saddr <pods> ip daddr != <cluster> masquerade
func (systemHost) masquerade(pods, cluster netip.Prefix) error {
	conn, err := nftables.New()
	if err != nil {
		return fmt.Errorf("cni: nftables: %w", err)
	}
	table := &nftables.Table{Family: nftables.TableFamilyIPv4, Name: natTable}
	// Adding first makes the delete succeed when there is no table yet.
	conn.AddTable(table)
	conn.DelTable(table)
	conn.AddTable(table)
	chain := conn.AddChain(&nftables.Chain{
		Name:     "postrouting",
		Table:    table,
		Type:     nftables.ChainTypeNAT,
		Hooknum:  nftables.ChainHookPostrouting,
		Priority: nftables.ChainPriorityNATSource,
	})
	exprs := append(matchPrefix(12, pods, expr.CmpOpEq), matchPrefix(16, cluster, expr.CmpOpNeq)...)
	conn.AddRule(&nftables.Rule{Table: table, Chain: chain, Exprs: append(exprs, &expr.Masq{})})
	if err := conn.Flush(); err != nil {
		return fmt.Errorf("cni: masquerade rule: %w", err)
	}
	return nil
}

func (systemHost) unmasquerade() error {
	conn, err := nftables.New()
	if err != nil {
		return fmt.Errorf("cni: nftables: %w", err)
	}
	table := &nftables.Table{Family: nftables.TableFamilyIPv4, Name: natTable}
	conn.AddTable(table)
	conn.DelTable(table)
	return conn.Flush()
}

// matchPrefix compares the IPv4 address at offset in the network header
// (12: source, 16: destination) with a prefix. From the nebula
// application's gateway.
func matchPrefix(offset uint32, p netip.Prefix, op expr.CmpOp) []expr.Any {
	p = p.Masked()
	var mask [4]byte
	for i := 0; i < p.Bits(); i++ {
		mask[i/8] |= 0x80 >> (i % 8)
	}
	addr := p.Addr().As4()
	return []expr.Any{
		&expr.Payload{DestRegister: 1, Base: expr.PayloadBaseNetworkHeader, Offset: offset, Len: 4},
		&expr.Bitwise{SourceRegister: 1, DestRegister: 1, Len: 4, Mask: mask[:], Xor: []byte{0, 0, 0, 0}},
		&expr.Cmp{Op: op, Register: 1, Data: addr[:]},
	}
}
