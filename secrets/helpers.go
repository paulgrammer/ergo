package secrets

import (
	"errors"
	"fmt"
	"strings"

	"ergo.services/ergo/gen"
)

var (
	// ErrNotRunning is returned when the application doesn't run on the
	// node asked.
	ErrNotRunning = errors.New("secrets: the application is not running")

	// ErrAccessDenied is returned when the secret's Access doesn't let the
	// calling node read it. Retrying won't help.
	ErrAccessDenied = errors.New("secrets: access denied")

	errNoOptions = errors.New("secrets: missing options in the application env")
)

// Get returns a secret from this node's keeper. It waits for the secret's
// first fetch.
func Get(process gen.Process, name string) (Value, error) {
	return GetFrom(process, process.Node().Name(), name)
}

// GetFrom returns a secret from the keeper on node, which checks the
// secret's Access.
func GetFrom(process gen.Process, node gen.Atom, name string) (Value, error) {
	out, err := call(process, node, requestGet{Name: name})
	if err != nil {
		return Value{}, err
	}
	return out.Values[0], nil
}

// List describes the secrets on node the caller may read, without their
// values.
func List(process gen.Process, node gen.Atom) ([]Info, error) {
	out, err := call(process, node, requestList{})
	if err != nil {
		return nil, err
	}
	return out.Infos, nil
}

// Watch subscribes the process to the Changed events of the keeper on node:
// HandleEvent gets a Changed for every new version of a secret there, and
// reads it with GetFrom. Watch once per node; a process monitors the event
// until it stops or DemonitorEvent.
func Watch(process gen.Process, node gen.Atom) error {
	_, err := process.MonitorEvent(Event(node))
	return err
}

// WatchGet watches node and returns the secret's current value: what
// follows is in HandleEvent. Call it once per secret; a process already
// watching node keeps doing so.
func WatchGet(process gen.Process, node gen.Atom, name string) (Value, error) {
	if err := Watch(process, node); err != nil && errors.Is(err, gen.ErrTargetExist) == false {
		return Value{}, err
	}
	return GetFrom(process, node, name)
}

// Event is the keeper's event on node, for Link/MonitorEvent.
func Event(node gen.Atom) gen.Event {
	return gen.Event{Name: EventName, Node: node}
}

func call(process gen.Process, node gen.Atom, request any) (reply, error) {
	v, err := process.CallWithTimeout(gen.ProcessID{Name: nameKeeper, Node: node}, request, DefaultCallTimeout)
	if err != nil {
		if errors.Is(err, gen.ErrProcessUnknown) {
			return reply{}, ErrNotRunning
		}
		return reply{}, err
	}
	out, ok := v.(reply)
	if ok == false {
		return reply{}, fmt.Errorf("secrets: unexpected reply %T", v)
	}
	if out.NotFound {
		return out, fmt.Errorf("%w: %s", ErrNotFound, strings.TrimPrefix(out.Error, "secrets: "))
	}
	if out.Denied {
		return out, fmt.Errorf("%w: %s", ErrAccessDenied, strings.TrimPrefix(out.Error, "secrets: "))
	}
	if out.Error != "" {
		return out, errors.New(out.Error)
	}
	return out, nil
}
