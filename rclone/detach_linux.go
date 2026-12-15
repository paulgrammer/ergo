//go:build linux

package rclone

import "golang.org/x/sys/unix"

// detach unmounts path lazily: it goes from the namespace now, and the kernel
// lets go once nothing uses it. Errors are ignored - it is the last resort.
func detach(path string) {
	_ = unix.Unmount(path, unix.MNT_DETACH)
}
