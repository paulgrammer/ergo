package cri

import (
	"ergo.services/ergo/gen"
)

// jobs runs runtime calls in goroutines, so an actor keeps answering while
// they take their time, and lets one operation at a time run on a pod.
type jobs struct {
	next    uint64
	pending map[uint64]func(any)
	busy    map[string][]func()
}

func newJobs() jobs {
	return jobs{pending: map[uint64]func(any){}, busy: map[string][]func(){}}
}

// start runs work in a goroutine, then hands its result to then, in the
// actor, once the actor gets the messageDone.
func (j *jobs) start(p gen.Process, work func() any, then func(any)) {
	j.next++
	id := j.next
	j.pending[id] = then
	node, pid := p.Node(), p.PID()
	go func() {
		result := work()
		if err := node.Send(pid, messageDone{id: id, result: result}); err != nil {
			node.Log().Debug("cri: hand a result back: %s", err)
			// The actor is gone: what the result holds goes with it.
			if d, ok := result.(interface{ discard() }); ok {
				d.discard()
			}
		}
	}()
}

// done runs what start was given for the result.
func (j *jobs) done(m messageDone) {
	then, ok := j.pending[m.id]
	if ok == false {
		return
	}
	delete(j.pending, m.id)
	then(m.result)
}

// serial runs f now if nothing runs on key, or after what does. f must call
// release(key) once it is done, maybe much later.
func (j *jobs) serial(key string, f func()) {
	if queue, running := j.busy[key]; running {
		j.busy[key] = append(queue, f)
		return
	}
	j.busy[key] = nil
	f()
}

// running reports whether an operation runs or waits on key.
func (j *jobs) running(key string) bool {
	_, ok := j.busy[key]
	return ok
}

// release lets the next operation queued on key run.
func (j *jobs) release(key string) {
	queue := j.busy[key]
	if len(queue) == 0 {
		delete(j.busy, key)
		return
	}
	j.busy[key] = queue[1:]
	queue[0]()
}
