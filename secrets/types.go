package secrets

import "time"

// Value is a secret as the keeper serves it.
type Value struct {
	Name string
	// Version changes whenever the secret does: the backend's version if it
	// has one, else a hash of Data.
	Version string
	Data    map[string]string
	// FetchedAt is when the keeper last read it from the backend.
	FetchedAt time.Time
	// ExpiresAt is when its lease ends; zero for a secret without one. The
	// keeper renews or replaces it before then.
	ExpiresAt time.Time
}

// Get returns a field of the secret ("" if it has none).
func (v Value) Get(field string) string { return v.Data[field] }

// Changed is published to EventName when a secret gets a new version, or
// can no longer be fetched (Error set, the last value still served). It has
// no value: call Get.
type Changed struct {
	Name    string
	Version string
	Error   string
}

// Info describes a secret the keeper holds, without its value.
type Info struct {
	Name      string
	Backend   string
	Version   string
	FetchedAt time.Time
	ExpiresAt time.Time
	// Error is the last fetch's error, if it failed.
	Error string
}
