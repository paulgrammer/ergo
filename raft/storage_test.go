package raft

import (
	"fmt"
	"testing"

	"go.etcd.io/raft/v3/raftpb"
)

func entry(term, index uint64) *raftpb.Entry {
	return &raftpb.Entry{Term: new(term), Index: new(index), Data: fmt.Appendf(nil, "%d/%d", term, index)}
}

func indexes(entries []*raftpb.Entry) []uint64 {
	var out []uint64
	for _, e := range entries {
		out = append(out, e.GetIndex())
	}
	return out
}

// Both stores keep the same things: the hard state, the log with conflicting
// entries replaced, and snapshots that drop the log before them.
func TestStores(t *testing.T) {
	dir := t.TempDir()
	open := map[string]func() store{
		"memory": func() store { return newMemoryStore() },
		"file": func() store {
			s, err := newFileStore(dir)
			if err != nil {
				t.Fatal(err)
			}
			return s
		},
	}
	for name, newStore := range open {
		t.Run(name, func(t *testing.T) {
			s := newStore()
			snap, hs, entries, err := s.load()
			if err != nil || snap.GetMetadata().GetIndex() != 0 || hs != nil || len(entries) != 0 {
				t.Fatalf("empty store: %v %v %v %v", snap, hs, entries, err)
			}

			hard := &raftpb.HardState{Term: new(uint64(2)), Vote: new(uint64(7)), Commit: new(uint64(3))}
			if err := s.save(hard, []*raftpb.Entry{entry(1, 1), entry(1, 2), entry(1, 3), entry(1, 4)}); err != nil {
				t.Fatal(err)
			}
			// A new leader overwrites 3 and 4.
			if err := s.save(nil, []*raftpb.Entry{entry(2, 3)}); err != nil {
				t.Fatal(err)
			}
			reopen := func() store {
				if name == "memory" {
					return s
				}
				if err := s.close(); err != nil {
					t.Fatal(err)
				}
				return newStore()
			}
			s = reopen()
			_, hs, entries, _ = s.load()
			if hs.GetTerm() != 2 || hs.GetVote() != 7 || hs.GetCommit() != 3 {
				t.Errorf("hard state: %v", hs)
			}
			if got := indexes(entries); fmt.Sprint(got) != "[1 2 3]" || entries[2].GetTerm() != 2 || string(entries[2].GetData()) != "2/3" {
				t.Errorf("entries after the overwrite: %v", got)
			}

			// A snapshot made here at 2 keeps the log from 2 on; load gives the
			// entries after the snapshot.
			meta := &raftpb.SnapshotMetadata{Index: new(uint64(2)), Term: new(uint64(1)),
				ConfState: &raftpb.ConfState{Voters: []uint64{7}}}
			if err := s.compact(&raftpb.Snapshot{Metadata: meta, Data: []byte("state")}, 2); err != nil {
				t.Fatal(err)
			}
			s = reopen()
			snap, _, entries, _ = s.load()
			if snap.GetMetadata().GetIndex() != 2 || string(snap.GetData()) != "state" || snap.GetMetadata().GetConfState().GetVoters()[0] != 7 {
				t.Errorf("snapshot: %v", snap)
			}
			if got := indexes(entries); fmt.Sprint(got) != "[3]" {
				t.Errorf("entries after compaction: %v", got)
			}

			// A snapshot from the leader replaces the whole log.
			meta = &raftpb.SnapshotMetadata{Index: new(uint64(10)), Term: new(uint64(3)), ConfState: &raftpb.ConfState{}}
			if err := s.install(&raftpb.Snapshot{Metadata: meta, Data: []byte("leader")}); err != nil {
				t.Fatal(err)
			}
			if err := s.save(nil, []*raftpb.Entry{entry(3, 11)}); err != nil {
				t.Fatal(err)
			}
			s = reopen()
			snap, _, entries, _ = s.load()
			if snap.GetMetadata().GetIndex() != 10 || string(snap.GetData()) != "leader" || fmt.Sprint(indexes(entries)) != "[11]" {
				t.Errorf("after install: %v %v", snap, indexes(entries))
			}
			if err := s.close(); err != nil {
				t.Error(err)
			}
		})
	}
}
