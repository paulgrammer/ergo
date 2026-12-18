//go:build !linux

package csi

// remountReadOnly has nothing to do off Linux, where plugins don't run from
// images: their containers would be Linux ones, in a virtual machine.
func remountReadOnly(target string) error {
	return nil
}
