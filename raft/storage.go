package raft

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"go.etcd.io/bbolt"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// store persists a group's raft state: the hard state (term, vote, commit),
// the log, and the latest snapshot. raft reads the log from an
// etcdraft.MemoryStorage, which is loaded from the store on start; the store
// only has to keep up with it. Only the group's actor uses it.
type store interface {
	// load returns what was saved. Entries are those after the snapshot.
	load() (*raftpb.Snapshot, *raftpb.HardState, []*raftpb.Entry, error)
	// save appends entries, replacing any from the first one's index on, and
	// the hard state unless it is empty.
	save(hs *raftpb.HardState, entries []*raftpb.Entry) error
	// install saves a snapshot received from the leader. It replaces the
	// whole log.
	install(snap *raftpb.Snapshot) error
	// compact saves a snapshot made here and drops the entries before
	// keepFrom.
	compact(snap *raftpb.Snapshot, keepFrom uint64) error
	close() error
}

// openStore opens the group's store: on disk in dir/<group> if dir is set,
// else the application's in-memory one.
func openStore(o Options, group string) (store, error) {
	if o.Dir == "" {
		return o.memory.get(group), nil
	}
	return newFileStore(filepath.Join(o.Dir, group))
}

// memoryStore keeps everything in memory, for tests and examples.
type memoryStore struct {
	mu      sync.Mutex
	snap    *raftpb.Snapshot
	hs      *raftpb.HardState
	entries []*raftpb.Entry
}

func newMemoryStore() *memoryStore {
	return &memoryStore{}
}

func (m *memoryStore) load() (*raftpb.Snapshot, *raftpb.HardState, []*raftpb.Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var snap *raftpb.Snapshot
	if m.snap != nil {
		snap = proto.Clone(m.snap).(*raftpb.Snapshot)
	}
	var hs *raftpb.HardState
	if m.hs != nil {
		hs = proto.Clone(m.hs).(*raftpb.HardState)
	}
	after := snap.GetMetadata().GetIndex()
	var entries []*raftpb.Entry
	for _, e := range m.entries {
		if e.GetIndex() > after {
			entries = append(entries, e)
		}
	}
	return snap, hs, entries, nil
}

func (m *memoryStore) save(hs *raftpb.HardState, entries []*raftpb.Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if etcdraft.IsEmptyHardState(hs) == false {
		m.hs = proto.Clone(hs).(*raftpb.HardState)
	}
	if len(entries) == 0 {
		return nil
	}
	first := entries[0].GetIndex()
	keep := m.entries[:0:0]
	for _, e := range m.entries {
		if e.GetIndex() < first {
			keep = append(keep, e)
		}
	}
	m.entries = append(keep, entries...)
	return nil
}

func (m *memoryStore) install(snap *raftpb.Snapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap = proto.Clone(snap).(*raftpb.Snapshot)
	m.entries = nil
	return nil
}

func (m *memoryStore) compact(snap *raftpb.Snapshot, keepFrom uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap = proto.Clone(snap).(*raftpb.Snapshot)
	m.entries = slices.DeleteFunc(m.entries, func(e *raftpb.Entry) bool { return e.GetIndex() < keepFrom })
	return nil
}

func (m *memoryStore) close() error { return nil }

var (
	bucketEntries = []byte("entries")
	bucketState   = []byte("state")
	keyHardState  = []byte("hardstate")
)

const (
	fileDB       = "raft.db"
	fileSnapshot = "snapshot"
)

// fileStore keeps the log and the hard state in a bbolt database, and the
// latest snapshot in a file beside it.
type fileStore struct {
	dir string
	db  *bbolt.DB
}

func newFileStore(dir string) (*fileStore, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("raft: %w", err)
	}
	// Timeout: a database still held by an actor being restarted is waited
	// for, not failed at once.
	db, err := bbolt.Open(filepath.Join(dir, fileDB), 0o600, &bbolt.Options{Timeout: 10 * time.Second})
	if err != nil {
		return nil, fmt.Errorf("raft: open %s: %w", dir, err)
	}
	err = db.Update(func(tx *bbolt.Tx) error {
		for _, b := range [][]byte{bucketEntries, bucketState} {
			if _, err := tx.CreateBucketIfNotExists(b); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("raft: %s: %w", dir, err)
	}
	return &fileStore{dir: dir, db: db}, nil
}

func indexKey(i uint64) []byte {
	return binary.BigEndian.AppendUint64(nil, i)
}

func (f *fileStore) load() (*raftpb.Snapshot, *raftpb.HardState, []*raftpb.Entry, error) {
	var snap *raftpb.Snapshot
	b, err := os.ReadFile(filepath.Join(f.dir, fileSnapshot))
	switch {
	case errors.Is(err, os.ErrNotExist):
	case err != nil:
		return nil, nil, nil, fmt.Errorf("raft: %w", err)
	default:
		snap = &raftpb.Snapshot{}
		if err := proto.Unmarshal(b, snap); err != nil {
			return nil, nil, nil, fmt.Errorf("raft: read the snapshot: %w", err)
		}
	}
	var hs *raftpb.HardState
	var entries []*raftpb.Entry
	err = f.db.View(func(tx *bbolt.Tx) error {
		if v := tx.Bucket(bucketState).Get(keyHardState); v != nil {
			hs = &raftpb.HardState{}
			if err := proto.Unmarshal(v, hs); err != nil {
				return err
			}
		}
		after := snap.GetMetadata().GetIndex()
		c := tx.Bucket(bucketEntries).Cursor()
		for k, v := c.Seek(indexKey(after + 1)); k != nil; k, v = c.Next() {
			e := &raftpb.Entry{}
			if err := proto.Unmarshal(v, e); err != nil {
				return err
			}
			entries = append(entries, e)
		}
		return nil
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("raft: read the log: %w", err)
	}
	return snap, hs, entries, nil
}

func (f *fileStore) save(hs *raftpb.HardState, entries []*raftpb.Entry) error {
	if etcdraft.IsEmptyHardState(hs) && len(entries) == 0 {
		return nil
	}
	return f.db.Update(func(tx *bbolt.Tx) error {
		if etcdraft.IsEmptyHardState(hs) == false {
			v, err := proto.Marshal(hs)
			if err != nil {
				return err
			}
			if err := tx.Bucket(bucketState).Put(keyHardState, v); err != nil {
				return err
			}
		}
		if len(entries) == 0 {
			return nil
		}
		b := tx.Bucket(bucketEntries)
		if err := deleteFrom(b, entries[0].GetIndex()); err != nil {
			return err
		}
		for _, e := range entries {
			v, err := proto.Marshal(e)
			if err != nil {
				return err
			}
			if err := b.Put(indexKey(e.GetIndex()), v); err != nil {
				return err
			}
		}
		return nil
	})
}

// deleteFrom removes the entries from index on: a new leader overwrote them.
func deleteFrom(b *bbolt.Bucket, index uint64) error {
	c := b.Cursor()
	for k, _ := c.Seek(indexKey(index)); k != nil; k, _ = c.Seek(indexKey(index)) {
		if err := b.Delete(k); err != nil {
			return err
		}
	}
	return nil
}

func (f *fileStore) install(snap *raftpb.Snapshot) error {
	if err := f.writeSnapshot(snap); err != nil {
		return err
	}
	return f.db.Update(func(tx *bbolt.Tx) error {
		return deleteFrom(tx.Bucket(bucketEntries), 0)
	})
}

func (f *fileStore) compact(snap *raftpb.Snapshot, keepFrom uint64) error {
	if err := f.writeSnapshot(snap); err != nil {
		return err
	}
	return f.db.Update(func(tx *bbolt.Tx) error {
		b := tx.Bucket(bucketEntries)
		c := b.Cursor()
		for k, _ := c.First(); k != nil && binary.BigEndian.Uint64(k) < keepFrom; k, _ = c.First() {
			if err := b.Delete(k); err != nil {
				return err
			}
		}
		return nil
	})
}

// writeSnapshot replaces the snapshot file, so a crash leaves the old one or
// the new one, never part of either.
func (f *fileStore) writeSnapshot(snap *raftpb.Snapshot) error {
	b, err := proto.Marshal(snap)
	if err != nil {
		return err
	}
	tmp := filepath.Join(f.dir, fileSnapshot+".tmp")
	file, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("raft: %w", err)
	}
	_, err = file.Write(b)
	if err == nil {
		err = file.Sync()
	}
	if cerr := file.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("raft: write the snapshot: %w", err)
	}
	if err := os.Rename(tmp, filepath.Join(f.dir, fileSnapshot)); err != nil {
		return fmt.Errorf("raft: write the snapshot: %w", err)
	}
	return nil
}

func (f *fileStore) close() error {
	return f.db.Close()
}
