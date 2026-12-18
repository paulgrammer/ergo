//go:build !unix

package exec

import (
	"errors"
	"io"
	"time"
)

var errUnsupported = errors.New("exec: commands run on Unix nodes only")

type hostProc struct{}

func startProc(p plan) (*hostProc, error)          { return nil, errUnsupported }
func (p *hostProc) pid() int                       { return 0 }
func (p *hostProc) signalName(name string) error   { return errUnsupported }
func (p *hostProc) terminate()                     {}
func (p *hostProc) kill()                          {}
func (p *hostProc) resize(rows, cols uint16) error { return errUnsupported }
func (p *hostProc) closeInput() error              { return errUnsupported }
func (p *hostProc) wait() (int, string, error)     { return -1, "", errUnsupported }
func (p *hostProc) close()                         {}
func (p *hostProc) write(b []byte) (int, error)    { return 0, errUnsupported }
func (p *hostProc) outputs() []io.Reader           { return nil }
func (p *hostProc) closeOutputs()                  {}
func runCollect(p plan, maxOutput int, grace time.Duration) (Result, error) {
	return Result{}, errUnsupported
}
