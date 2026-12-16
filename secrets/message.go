package secrets

import (
	"time"

	"ergo.services/ergo/gen"
)

// Requests to the keeper, from this node or others.

type requestGet struct {
	Name string
}

type requestList struct{}

type reply struct {
	Values   []Value
	Infos    []Info
	Error    string
	NotFound bool
	Denied   bool
}

// Internal messages: fetches and renewals run in goroutines and report back.

type messageFetch struct {
	name string
	gen  uint64
}

type messageFetched struct {
	name    string
	fetched Fetched
	err     error
	at      time.Time
}

type messageRenew struct {
	name string
	gen  uint64
}

type messageRenewed struct {
	name     string
	lease    string
	duration time.Duration
	err      error
	at       time.Time
}

// waiter is a Get waiting for a secret's first fetch.
type waiter struct {
	to  gen.PID
	ref gen.Ref
}

// networkTypes are registered on load, in dependency order.
func networkTypes() []any {
	return []any{
		Value{},
		Changed{},
		Info{},
		requestGet{},
		requestList{},
		reply{},
	}
}
