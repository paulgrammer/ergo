//go:build !linux

package cni

import (
	"errors"
	"net/netip"
)

// errLinuxOnly is what the system's host answers elsewhere; validate
// refuses to start before it comes to that.
var errLinuxOnly = errors.New("cni: the pod network needs Linux: IPv4 forwarding and nftables")

type systemHost struct{}

func newSystemHost(Options) host {
	return systemHost{}
}

func (systemHost) enableForwarding() error                     { return errLinuxOnly }
func (systemHost) masquerade(pods, cluster netip.Prefix) error { return errLinuxOnly }
func (systemHost) unmasquerade() error                         { return nil }
