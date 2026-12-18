package csi

import "syscall"

// remountReadOnly makes the mount at target read-only, in the node's mount
// namespace only.
func remountReadOnly(target string) error {
	return syscall.Mount("", target, "", syscall.MS_REMOUNT|syscall.MS_BIND|syscall.MS_RDONLY, "")
}
