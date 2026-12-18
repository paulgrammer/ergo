package cni

import (
	"encoding/binary"
	"fmt"
	"net/netip"
)

// subnetCount is how many subnets of SubnetBits ClusterCIDR holds.
func subnetCount(o Options) int {
	return 1 << (o.SubnetBits - o.ClusterCIDR.Bits())
}

// subnetAt is the i-th subnet of ClusterCIDR, from 0.
func subnetAt(o Options, i int) netip.Prefix {
	base := o.ClusterCIDR.Masked().Addr().As4()
	n := binary.BigEndian.Uint32(base[:]) + uint32(i)<<(32-o.SubnetBits)
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], n)
	return netip.PrefixFrom(netip.AddrFrom4(b), o.SubnetBits)
}

// subnets lists ClusterCIDR's subnets, in order.
func subnets(o Options) []netip.Prefix {
	n := subnetCount(o)
	out := make([]netip.Prefix, n)
	for i := range n {
		out[i] = subnetAt(o, i)
	}
	return out
}

// gateway is the bridge's address in a subnet: its first.
func gateway(subnet netip.Prefix) netip.Addr {
	return subnet.Masked().Addr().Next()
}

// inCluster checks that a subnet read back from the store is one of
// ClusterCIDR's, of the size this node uses.
func inCluster(o Options, subnet netip.Prefix) error {
	if subnet.Bits() != o.SubnetBits || o.ClusterCIDR.Contains(subnet.Addr()) == false || subnet != subnet.Masked() {
		return fmt.Errorf("cni: %s is not a /%d of %s", subnet, o.SubnetBits, o.ClusterCIDR)
	}
	return nil
}
