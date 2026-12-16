package rclone

import (
	"time"

	"ergo.services/ergo/gen"
)

// requestMount asks the mounter to mount. It crosses the wire for MountOn.
type requestMount struct {
	Drive Drive
}

// requestUnmount asks the mounter to unmount a mount by name.
type requestUnmount struct {
	Name string
}

// requestList asks the mounter for its mounts.
type requestList struct {
	// All is unused today; EDF does not encode a struct without fields.
	All bool
}

// requestFile is a file operation on a drive, run directly on its remote.
type requestFile struct {
	Drive string
	Op    string
	Path  string
	Data  []byte
	// ModTime is the modification time of a written file (zero: now).
	ModTime time.Time
	// Offset and Length select part of a file to read; Length < 0 reads
	// to the end.
	Offset int64
	Length int64
}

const (
	opWrite  = "write"
	opRead   = "read"
	opStat   = "stat"
	opRemove = "remove"
	opList   = "list"
	opMkdir  = "mkdir"
	opRmdir  = "rmdir"
)

// reply is the mounter's answer. Error carries a failure across the wire;
// NotExist marks ErrNotExist.
type reply struct {
	Mounts   []MountInfo
	Files    []fileStat
	Data     []byte
	Error    string
	NotExist bool
}

// messageFileDone hands the actor a file operation's result to answer the
// caller with: the operation runs in its own goroutine.
type messageFileDone struct {
	to    gen.PID
	ref   gen.Ref
	drive string
	op    string
	reply reply
}

// messageMount (re)mounts a mount the mounter holds.
type messageMount struct {
	name string
}

// messageExited is sent by the goroutine watching a mount when it ends. gen
// tells a mount from an earlier one with the same name.
type messageExited struct {
	name string
	gen  uint64
	err  error
}

// networkTypes are the types that cross the wire and must be registered with
// EDF on every node running the application. A struct comes after the types
// it holds.
func networkTypes() []any {
	return []any{
		State(""),
		Remote{},
		Access{},
		Drive{},
		MountInfo{},
		MountUp{},
		MountDown{},
		requestMount{},
		requestUnmount{},
		requestList{},
		requestFile{},
		fileStat{},
		reply{},
	}
}
