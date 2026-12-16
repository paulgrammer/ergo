//go:build !unix

package exec

import (
	"errors"
	"os"
	"time"
)

var errUnsupported = errors.New("exec: commands run on Unix nodes only")

type proc struct {
	outs []*os.File
}

func startProc(p plan) (*proc, error)          { return nil, errUnsupported }
func (p *proc) pid() int                       { return 0 }
func (p *proc) signalName(name string) error   { return errUnsupported }
func (p *proc) terminate()                     {}
func (p *proc) kill()                          {}
func (p *proc) resize(rows, cols uint16) error { return errUnsupported }
func (p *proc) closeInput() error              { return errUnsupported }
func (p *proc) wait() (int, string, error)     { return -1, "", errUnsupported }
func (p *proc) close()                         {}
func (p *proc) write(b []byte) (int, error)    { return 0, errUnsupported }
func runCollect(p plan, maxOutput int, grace time.Duration) (Result, error) {
	return Result{}, errUnsupported
}
