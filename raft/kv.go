package raft

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"maps"
	"slices"
	"strings"

	"ergo.services/ergo/gen"
)

// The built-in key-value store, the state machine of a group with no
// Machine. Every key keeps a revision: the index of the log entry that last
// wrote it, so revisions only grow, and a compare-and-swap names the
// revision it expects.

// Get returns a key of the group's key-value store, or ErrNotFound. The read
// is linearizable: it sees every write that completed before it.
func Get(process gen.Process, group, key string) (KV, error) {
	out, err := callData(process, group, requestQuery{Query: kvQuery(queryGet, key), KV: true})
	if err != nil {
		return KV{}, err
	}
	rev, n := binary.Uvarint(out)
	if n <= 0 {
		return KV{}, errBadEnvelope
	}
	return KV{Key: key, Value: out[n:], Revision: rev}, nil
}

// List returns the keys that start with prefix, sorted, with their values.
// The read is linearizable.
func List(process gen.Process, group, prefix string) ([]KV, error) {
	out, err := callData(process, group, requestQuery{Query: kvQuery(queryList, prefix), KV: true})
	if err != nil {
		return nil, err
	}
	var list []KV
	if err := gob.NewDecoder(bytes.NewReader(out)).Decode(&list); err != nil {
		return nil, err
	}
	return list, nil
}

// Put writes a key and returns its new revision.
func Put(process gen.Process, group, key string, value []byte) (uint64, error) {
	return kvWrite(process, group, kvCommand{op: cmdPut, key: key, value: value})
}

// Delete removes a key and returns the revision of the removal, or
// ErrNotFound.
func Delete(process gen.Process, group, key string) (uint64, error) {
	return kvWrite(process, group, kvCommand{op: cmdDelete, key: key})
}

// CompareAndSwap writes a key only if its revision is still revision (0: the
// key must not exist), and returns its new revision. Otherwise it returns
// ErrRevisionMismatch and changes nothing.
func CompareAndSwap(process gen.Process, group, key string, revision uint64, value []byte) (uint64, error) {
	return kvWrite(process, group, kvCommand{op: cmdCAS, key: key, revision: revision, value: value})
}

// Watch subscribes the process to the group's event on the local node, and
// returns the keys under prefix as they are now. Every write applied from
// then on arrives in HandleEvent as KVChanged - for every key; filter them
// by prefix - with LeaderChanged too. Revisions tell writes already seen in
// the list from new ones.
//
// Watch again from the same process is fine: the subscription is kept. If
// the list can't be read, a subscription this call made is dropped, so the
// call can simply be retried.
func Watch(process gen.Process, group, prefix string) ([]KV, error) {
	subscribed, err := subscribe(process, group)
	if err != nil {
		return nil, err
	}
	list, err := List(process, group, prefix)
	if err != nil && subscribed {
		_ = process.DemonitorEvent(Event(process, group))
	}
	return list, err
}

func kvWrite(process gen.Process, group string, c kvCommand) (uint64, error) {
	out, err := callData(process, group, requestPropose{Command: c.encode(), KV: true})
	if err != nil {
		return 0, err
	}
	rev, n := binary.Uvarint(out)
	if n <= 0 {
		return 0, errBadEnvelope
	}
	return rev, nil
}

const (
	cmdPut    byte = 'p'
	cmdDelete byte = 'd'
	cmdCAS    byte = 'c'

	queryGet  byte = 'g'
	queryList byte = 'l'
)

type kvCommand struct {
	op       byte
	key      string
	revision uint64
	value    []byte
}

func (c kvCommand) encode() []byte {
	b := make([]byte, 0, 24+len(c.key)+len(c.value))
	b = append(b, c.op)
	b = binary.AppendUvarint(b, c.revision)
	b = binary.AppendUvarint(b, uint64(len(c.key)))
	b = append(b, c.key...)
	return append(b, c.value...)
}

func decodeKVCommand(b []byte) (kvCommand, error) {
	var c kvCommand
	if len(b) < 1 {
		return c, errBadEnvelope
	}
	c.op = b[0]
	b = b[1:]
	rev, n := binary.Uvarint(b)
	if n <= 0 {
		return c, errBadEnvelope
	}
	b = b[n:]
	size, n := binary.Uvarint(b)
	if n <= 0 || uint64(len(b)-n) < size {
		return c, errBadEnvelope
	}
	b = b[n:]
	c.revision = rev
	c.key = string(b[:size])
	c.value = bytes.Clone(b[size:])
	return c, nil
}

func kvQuery(op byte, key string) []byte {
	return append([]byte{op}, key...)
}

type kvValue struct {
	Value    []byte
	Revision uint64
}

// kvMachine is the key-value store's state machine. The writes it applied
// wait in changes until the group's actor publishes them.
type kvMachine struct {
	group   string
	data    map[string]kvValue
	changes []KVChanged
}

func newKV(group string) *kvMachine {
	return &kvMachine{group: group, data: map[string]kvValue{}}
}

func (m *kvMachine) Apply(index uint64, command []byte) ([]byte, error) {
	c, err := decodeKVCommand(command)
	if err != nil {
		return nil, err
	}
	current, exists := m.data[c.key]
	switch c.op {
	case cmdPut:
	case cmdCAS:
		if current.Revision != c.revision {
			return nil, ErrRevisionMismatch
		}
	case cmdDelete:
		if exists == false {
			return nil, ErrNotFound
		}
		delete(m.data, c.key)
		m.changes = append(m.changes, KVChanged{Group: m.group, Key: c.key, Revision: index, Deleted: true})
		return binary.AppendUvarint(nil, index), nil
	default:
		return nil, errors.New("raft: unknown key-value command")
	}
	m.data[c.key] = kvValue{Value: c.value, Revision: index}
	m.changes = append(m.changes, KVChanged{Group: m.group, Key: c.key, Value: c.value, Revision: index})
	return binary.AppendUvarint(nil, index), nil
}

func (m *kvMachine) Query(query []byte) ([]byte, error) {
	if len(query) < 1 {
		return nil, errors.New("raft: empty key-value query")
	}
	key := string(query[1:])
	switch query[0] {
	case queryGet:
		v, ok := m.data[key]
		if ok == false {
			return nil, ErrNotFound
		}
		return append(binary.AppendUvarint(nil, v.Revision), v.Value...), nil
	case queryList:
		list := []KV{}
		for _, k := range slices.Sorted(maps.Keys(m.data)) {
			if strings.HasPrefix(k, key) {
				v := m.data[k]
				list = append(list, KV{Key: k, Value: v.Value, Revision: v.Revision})
			}
		}
		var b bytes.Buffer
		if err := gob.NewEncoder(&b).Encode(list); err != nil {
			return nil, err
		}
		return b.Bytes(), nil
	}
	return nil, errors.New("raft: unknown key-value query")
}

func (m *kvMachine) Snapshot() ([]byte, error) {
	var b bytes.Buffer
	if err := gob.NewEncoder(&b).Encode(m.data); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}

func (m *kvMachine) Restore(snapshot []byte) error {
	data := map[string]kvValue{}
	if len(snapshot) > 0 {
		if err := gob.NewDecoder(bytes.NewReader(snapshot)).Decode(&data); err != nil {
			return err
		}
	}
	m.data = data
	return nil
}

// drain returns the writes applied since the last call.
func (m *kvMachine) drain() []KVChanged {
	c := m.changes
	m.changes = nil
	return c
}
