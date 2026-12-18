package raft

import (
	"bytes"
	"fmt"

	"ergo.services/ergo/gen"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// Raft messages travel between the group's actors as Ergo messages. Each
// peer has an outbox: a goroutine that sends for the actor, so a peer that
// is down or slow to dial never holds up the actor's clock. What can't be
// delivered is reported back to raft, which sends it again.

type outgoing struct {
	message any
	id      uint64 // the peer's raft ID
	// snapshot chunks: last marks the final one of a snapshot.
	snapshot bool
	last     bool
}

type outbox struct {
	queue chan outgoing
}

// startOutbox starts the goroutine sending to a peer's actor. It reports
// failures to self through the node, which is safe from any goroutine.
func startOutbox(node gen.Node, self gen.PID, to gen.ProcessID) *outbox {
	o := &outbox{queue: make(chan outgoing, outboxSize)}
	// A report that can't be sent finds the actor gone: nothing to tell.
	go func() {
		failed := false // a chunk of the current snapshot was lost
		for m := range o.queue {
			err := node.Send(to, m.message)
			if m.snapshot == false {
				if err != nil {
					_ = node.Send(self, messageUnreachable{id: m.id})
				}
				continue
			}
			failed = failed || err != nil
			if m.last {
				_ = node.Send(self, messageSnapshotSent{id: m.id, ok: failed == false})
				failed = false
			}
		}
	}()
	return o
}

func (o *outbox) put(m outgoing) bool {
	select {
	case o.queue <- m:
		return true
	default:
		return false
	}
}

func (o *outbox) close() {
	close(o.queue)
}

// send hands raft's messages to the peers' outboxes.
func (a *groupActor) send(messages []*raftpb.Message) {
	for _, m := range messages {
		to := m.GetTo()
		peer, known := a.names[to]
		if known == false {
			a.Log().Debug("raft: %s: no node known for raft ID %x", a.group.Name, to)
			a.unreachable(m)
			continue
		}
		o, ok := a.outboxes[peer]
		if ok == false {
			o = startOutbox(a.Node(), a.PID(), gen.ProcessID{Name: a.name, Node: peer})
			a.outboxes[peer] = o
		}
		if m.GetType() == raftpb.MsgSnap {
			a.sendSnapshot(o, m)
			continue
		}
		data, err := proto.Marshal(m)
		if err != nil {
			a.Log().Error("raft: %s: marshal a message: %s", a.group.Name, err)
			continue
		}
		if o.put(outgoing{message: messageRaft{From: a.self, Data: data}, id: to}) == false {
			a.unreachable(m)
		}
	}
}

// sendSnapshot splits a snapshot into chunks of at most MaxMessageSize.
func (a *groupActor) sendSnapshot(o *outbox, m *raftpb.Message) {
	data := m.GetSnapshot().GetData()
	header := proto.Clone(m).(*raftpb.Message)
	header.Snapshot.Data = nil
	hb, err := proto.Marshal(header)
	if err != nil {
		a.Log().Error("raft: %s: marshal a snapshot: %s", a.group.Name, err)
		a.unreachable(m)
		return
	}
	size := max(a.options.MaxMessageSize-len(hb)-512, 512)
	total := max((len(data)+size-1)/size, 1)
	index := m.GetSnapshot().GetMetadata().GetIndex()
	a.Log().Info("raft: %s: sending snapshot %d (%d bytes, %d chunks) to %s", a.group.Name, index, len(data), total, a.names[m.GetTo()])
	for seq := range total {
		chunk := data[min(seq*size, len(data)):min((seq+1)*size, len(data))]
		c := messageSnapshot{From: a.self, Index: index, Seq: seq, Total: total, Header: hb, Data: chunk}
		if o.put(outgoing{message: c, id: m.GetTo(), snapshot: true, last: seq == total-1}) == false {
			a.unreachable(m)
			return
		}
	}
}

// unreachable tells raft a message didn't leave.
func (a *groupActor) unreachable(m *raftpb.Message) {
	a.rn.ReportUnreachable(m.GetTo())
	if m.GetType() == raftpb.MsgSnap {
		a.rn.ReportSnapshot(m.GetTo(), etcdraft.SnapshotFailure)
	}
}

// assembly collects the chunks of a snapshot from one peer.
type assembly struct {
	index  uint64
	parts  [][]byte
	got    int
	header []byte
}

// receiveChunk adds a chunk, and returns the whole message once every chunk
// of its snapshot is in.
func (a *groupActor) receiveChunk(c messageSnapshot) (*raftpb.Message, error) {
	a.chunks++
	if c.Total <= 0 || c.Seq < 0 || c.Seq >= c.Total {
		return nil, fmt.Errorf("chunk %d of %d", c.Seq, c.Total)
	}
	as, ok := a.assemblies[c.From]
	if ok == false || as.index != c.Index || len(as.parts) != c.Total {
		as = &assembly{index: c.Index, parts: make([][]byte, c.Total), header: c.Header}
		a.assemblies[c.From] = as
	}
	if as.parts[c.Seq] == nil {
		as.parts[c.Seq] = append([]byte{}, c.Data...)
		as.got++
	}
	if as.got < c.Total {
		return nil, nil
	}
	delete(a.assemblies, c.From)
	m := &raftpb.Message{}
	if err := proto.Unmarshal(as.header, m); err != nil {
		return nil, err
	}
	if m.GetSnapshot() == nil {
		return nil, fmt.Errorf("a snapshot message without a snapshot")
	}
	m.Snapshot.Data = bytes.Join(as.parts, nil)
	return m, nil
}

// learn records which node a raft ID is, if the ID matches.
func (a *groupActor) learn(node gen.Atom, id uint64) {
	if node == "" || nodeID(node) != id {
		return
	}
	if _, known := a.names[id]; known == false {
		a.names[id] = node
	}
}

// raftLogger sends raft's log to the actor's, its chatty Info as Debug.
type raftLogger struct {
	log   gen.Log
	group string
}

func (l raftLogger) text(v ...any) string { return "raft: " + l.group + ": " + fmt.Sprint(v...) }
func (l raftLogger) textf(f string, v ...any) string {
	return "raft: " + l.group + ": " + fmt.Sprintf(f, v...)
}

func (l raftLogger) Debug(v ...any)              { l.log.Debug("%s", l.text(v...)) }
func (l raftLogger) Debugf(f string, v ...any)   { l.log.Debug("%s", l.textf(f, v...)) }
func (l raftLogger) Info(v ...any)               { l.log.Debug("%s", l.text(v...)) }
func (l raftLogger) Infof(f string, v ...any)    { l.log.Debug("%s", l.textf(f, v...)) }
func (l raftLogger) Warning(v ...any)            { l.log.Warning("%s", l.text(v...)) }
func (l raftLogger) Warningf(f string, v ...any) { l.log.Warning("%s", l.textf(f, v...)) }
func (l raftLogger) Error(v ...any)              { l.log.Error("%s", l.text(v...)) }
func (l raftLogger) Errorf(f string, v ...any)   { l.log.Error("%s", l.textf(f, v...)) }
func (l raftLogger) Fatal(v ...any)              { panic(l.text(v...)) }
func (l raftLogger) Fatalf(f string, v ...any)   { panic(l.textf(f, v...)) }
func (l raftLogger) Panic(v ...any)              { panic(l.text(v...)) }
func (l raftLogger) Panicf(f string, v ...any)   { panic(l.textf(f, v...)) }
