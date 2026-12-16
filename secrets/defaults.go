package secrets

import (
	"time"

	"ergo.services/ergo/gen"
)

const (
	// Name is the application name.
	Name gen.Atom = "secrets"

	// EventName is the event the keeper publishes Changed to. It carries a
	// secret's name and version, never its value: Ergo can't limit who
	// subscribes, so a watcher reads the new value with Get, which checks
	// Access.
	EventName gen.Atom = "secrets"

	// DefaultRefreshInterval is how often a secret without a lease is fetched
	// again, to pick up a rotation.
	DefaultRefreshInterval = 5 * time.Minute

	// DefaultRetryInterval is how long a failed fetch waits before the next
	// try. The last value is served meanwhile.
	DefaultRetryInterval = 5 * time.Second

	// DefaultFetchTimeout bounds one fetch, or one lease renewal.
	DefaultFetchTimeout = 30 * time.Second

	// DefaultCallTimeout bounds Get and List, in seconds. A Get waits for
	// the first fetch of a secret.
	DefaultCallTimeout = 30

	nameSup    gen.Atom = "secrets_sup"
	nameKeeper gen.Atom = "secrets_keeper"
)
