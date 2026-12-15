//go:build rclone_all_backends

package rclone

// Every backend rclone has.
import (
	_ "github.com/rclone/rclone/backend/all"
	_ "github.com/rclone/rclone/cmd/mount"
	_ "github.com/rclone/rclone/cmd/mount2"
)
