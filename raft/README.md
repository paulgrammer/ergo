# raft Application

Replicated state for Ergo nodes, with [Raft](https://raft.github.io): a log that a majority of nodes agrees on, applied in the same order to a state machine on each. A leader is elected, writes go through it, and as long as a majority of the nodes is up the group keeps working and loses nothing that was committed. Where `ergo.services/actor/leader` only elects a leader, this replicates data too, and can't end up with two leaders after a network split.

Raft is [etcd's implementation](https://github.com/etcd-io/raft), driven by an actor per group: raft messages travel between the nodes as Ergo messages, and the log is kept on disk with [bbolt](https://github.com/etcd-io/bbolt).

A **group** is one replicated log. Its state machine is either:

- **Yours.** Implement `StateMachine` (`Apply`, `Query`, `Snapshot`, `Restore`), then `Propose` commands and `Query` it.
- **The built-in key-value store** (the default). `Get`, `List`, `Put`, `Delete`, `CompareAndSwap`, and `Watch` for changes. Every key has a revision.

## Installation

```bash
go get github.com/paulgrammer/ergo/raft
```

## Starting

Load and start the raft application on each node of the group, with the same peers:

```go
import (
    "ergo.services/ergo"
    "ergo.services/ergo/gen"
    "github.com/paulgrammer/ergo/raft"
)

func main() {
    options := gen.NodeOptions{
        Applications: []gen.ApplicationBehavior{
            raft.CreateApp(raft.Options{
                Groups: []raft.Group{{
                    Name:  "config",
                    Peers: []gen.Atom{"node@n1", "node@n2", "node@n3"},
                    // Machine: nil, so the built-in key-value store.
                }},
                Dir: "/var/lib/raft", // "" keeps everything in memory
            }),
        },
    }
    options.Network.Acceptors = []gen.AcceptorOptions{{Host: "0.0.0.0", Port: gen.DefaultPort}}

    node, _ := ergo.StartNode("node@n1", options)
    node.Wait()
}
```

The nodes must reach each other, through the registrar or static routes. `Peers` only matter the first time: a node with no state that is one of them starts the group. After that the members are what the log says (see Membership).

The application registers the types its actors exchange as it loads. A node that loads it with the network off, and starts the network later with `NetworkStart`, registers them itself once the network is up:

```go
node.Network().RegisterTypes(raft.NetworkTypes())
```

## Using from actors

The key-value store:

```go
rev, err := raft.Put(process, "config", "feature/x", []byte("on"))
kv, err := raft.Get(process, "config", "feature/x")        // kv.Value, kv.Revision; ErrNotFound if missing
list, err := raft.List(process, "config", "feature/")      // sorted by key
rev, err = raft.CompareAndSwap(process, "config", "feature/x", kv.Revision, []byte("off"))
if errors.Is(err, raft.ErrRevisionMismatch) {
    // someone wrote it since we read it
}
rev, err = raft.Delete(process, "config", "feature/x")

// Changes, as they are applied on this node: KVChanged in HandleEvent.
current, err := raft.Watch(process, "config", "feature/")
```

A key's revision is the index of the log entry that last wrote it, so revisions only grow. `CompareAndSwap` with revision 0 creates a key only if it doesn't exist.

`Watch` (and `Monitor`) may be called again from the same process: the subscription is kept. If the list can't be read, a subscription the call made is dropped, so a failed `Watch` can simply be retried.

A state machine of your own:

```go
type counter struct{ n int64 }

func (c *counter) Apply(index uint64, cmd []byte) ([]byte, error) {
    c.n += int64(binary.BigEndian.Uint64(cmd))
    return binary.BigEndian.AppendUint64(nil, uint64(c.n)), nil
}
func (c *counter) Query(q []byte) ([]byte, error)  { return binary.BigEndian.AppendUint64(nil, uint64(c.n)), nil }
func (c *counter) Snapshot() ([]byte, error)       { return binary.BigEndian.AppendUint64(nil, uint64(c.n)), nil }
func (c *counter) Restore(b []byte) error          { c.n = int64(binary.BigEndian.Uint64(b)); return nil }

raft.Group{Name: "counter", Peers: peers, Machine: func() raft.StateMachine { return &counter{} }}

out, err := raft.Propose(process, "counter", binary.BigEndian.AppendUint64(nil, 5))
out, err = raft.Query(process, "counter", nil)
```

- `Apply` must be deterministic: every node applies the same commands in the same order. Its result and error go back to the caller of `Propose`.
- `Propose` returns once the entry is committed and applied on this node. A follower forwards it to the leader.
- `Query` is linearizable: it sees every write that completed before it started, also on a follower. It asks the leader for its commit index (raft's ReadIndex), waits until this node has applied that far, then runs `Query` here.
- `Snapshot` and `Restore` let the log be dropped. Every `SnapshotEntries` entries the state is snapshotted, and a node too far behind gets the snapshot instead of the log.

The state machine is called from the group's actor only, one call at a time.

### Errors

| Error | When |
|---|---|
| `ErrNoLeader` | No leader to take the proposal or read: an election is under way, too few nodes are up, or this node is starting and hasn't learned the members yet |
| `ErrLeaderChanged` | A new term began while the call waited. The proposal **may still be applied**: read before retrying a write that isn't idempotent |
| `ErrTimeout` | No answer within `DefaultProposalTimeout` (10s). Same caveat |
| `ErrNotMember` | This node isn't a member of the group: not in `Peers` and not added yet, or removed |
| `ErrRevisionMismatch` | `CompareAndSwap` found another revision |
| `ErrNotFound` | `Get` or `Delete` of a key that isn't there |
| `ErrNotRunning` | The group doesn't run on that node |

## Status and events

```go
status, err := raft.Status(process, "config")               // Role, Leader, Term, Commit, Applied, Voters, Learners
status, err = raft.StatusOn(process, "node@n2", "config")   // as another node sees it
status, err = raft.Monitor(process, "config")               // and subscribe to the group's event
```

The group's event, `raft_<group>` on each node, carries `LeaderChanged{Group, Leader, Term}` (Leader is empty while there is none) and, for the key-value store, `KVChanged{Group, Key, Value, Revision, Deleted}`. A node restarted from disk applies its log again and publishes those writes again; their revisions tell them apart.

## Membership

A node joins by running the application with the group and no `Peers` (or peers without itself). It waits until a member adds it:

```go
err := raft.AddLearner(process, "config", "node@n4")   // gets the log, doesn't vote
// ... once it has caught up (StatusOn shows its Applied):
err = raft.AddVoter(process, "config", "node@n4")
err = raft.RemoveMember(process, "config", "node@n1")
err = raft.TransferLeadership(process, "config", "node@n2")
```

The `On` variants (`AddVoterOn`, `AddLearnerOn`, `RemoveMemberOn`) ask a member on another node. Changes go through the log as one-at-a-time ConfChangeV2 entries; a second change proposed while one is in flight is dropped by raft and fails with `ErrTimeout`.

A node's raft ID is the FNV-64 hash of its name. Two peers whose names hash the same are refused, and so is adding a node that collides with a member. The name behind each ID travels with the membership change, so nodes that join later know where to send.

## Who may do what

`Options.ManageFrom` lists, as regexps on node names, the other nodes that may change the members, transfer the leadership, and propose through this node. Nil means every node; an empty list means none. Processes on the node itself always may. `StatusOn` is open to every node.

A refused request fails with an error that says the node `may not manage` the group.

## Processes

| Process | Role |
|---|---|
| `raft_sup` | Supervisor (one-for-one, transient) |
| `raft_<group>` | One per group: drives raft, persists the log, sends and receives raft messages, applies entries, answers the calls, publishes the group's event |
| `raft_radar` | Reports to the radar application, when `Options.Radar` is set (see Health and metrics) |

The application is permanent: if a group's actor can't be kept up, the node stops. A restarted actor loads its state from the store again (also the in-memory one, which lives as long as the application).

## Options

| Option | Default | Description |
|---|---|---|
| Groups | required | The groups: `Name`, `Peers` (the first voters) and `Machine` (nil: the key-value store) |
| Dir | memory | Keeps each group's log and snapshot in `Dir/<group>` (a bbolt database and a snapshot file). In memory, a node that restarts comes back empty: a new member that has forgotten its votes. Use a directory for anything that matters. |
| ManageFrom | every node | Node names (regexps) that may manage the groups here from other nodes. Empty: none. |
| TickInterval | 100ms | raft's clock |
| ElectionTicks / HeartbeatTicks | 10 / 1 | A follower that hears nothing for 10-20 ticks starts an election; the leader sends heartbeats every tick |
| SnapshotEntries | 10000 | Entries applied between two snapshots. The log before a snapshot is dropped, but for the last `DefaultTrailingEntries` (5000, at most SnapshotEntries) |
| MaxMessageSize | 1 MiB | The largest message between nodes: a batch of entries, or a snapshot chunk |
| Radar / RadarInterval | false / 2s | Report health and metrics to the radar application |

raft runs with PreVote and CheckQuorum, so a node cut off from the others doesn't disrupt the group when it comes back, and a leader that can't hear a majority steps down.

## Health and metrics

With `Radar: true`, the groups are reported to the [radar application](https://docs.ergo.services/extra-library/applications/radar), which must run on the node too, listed before raft:

```go
Applications: []gen.ApplicationBehavior{
    radar.CreateApp(radar.Options{Port: 9090}),
    raft.CreateApp(raft.Options{Radar: true, ...}),
}
```

- **Readiness:** each group is a signal, `raft_<group>`, up while a leader is known and this node has applied what it knows is committed.
- **Metrics** on `/metrics`, each with radar's `node` label:

| Metric | Type | What |
|---|---|---|
| `raft_term{group}` | gauge | The current term |
| `raft_commit_index{group}` | gauge | The last entry known to be committed |
| `raft_applied_index{group}` | gauge | The last entry applied on this node |
| `raft_is_leader{group}` | gauge | 1 while this node leads |
| `raft_voters{group}` | gauge | The number of voters |
| `raft_proposals_total{group,result}` | counter | Proposals made on this node; `result` is `ok`, `error`, `no_leader`, `leader_changed`, `timeout` or `not_member` |

## How it works

Each group's actor holds an etcd `RawNode`, which has no goroutines of its own. A timer calls `Tick`; a message from a peer is handed to `Step`. Then each `Ready` is handled in raft's order: the hard state, new entries and any snapshot are written to the store (bbolt, synced), messages are sent, committed entries are applied, and `Advance` is called.

- **Transport.** A raft message is marshaled into an Ergo message to `raft_<group>` on the peer's node. Each peer has an outbox goroutine, so a peer that is down or slow to dial never holds up the actor; what can't be delivered is reported to raft, which sends it again. Snapshots are split into chunks of at most `MaxMessageSize` and put back together on the other side.
- **Proposals.** Each entry carries the proposal's ID and the node that made it. A follower's proposal reaches the leader through raft, and when the entry is applied on the follower, the follower answers its caller.
- **Storage.** raft reads the log from an in-memory `MemoryStorage`, loaded from the store at start. The store keeps the log, the hard state and the latest snapshot.

## Tests

```bash
go test -race ./...
```

The tests run real Ergo nodes in one process: a three-node group that elects a leader, takes proposals through a follower, survives losing its leader, restarts from disk, installs a chunked snapshot on a node left behind, changes its members, and answers reads that see the last write.

## Examples

[`examples/kv`](examples/kv): a replicated key-value store on three nodes, with an HTTP API on each (get, put, delete, list, watch, status). Stop the leader and another takes over within a couple of seconds, with every key:

```bash
cd examples/kv && docker compose up --build -d
curl -X PUT --data hello localhost:9081/kv/greeting
docker compose stop kv1
curl localhost:9082/kv/greeting
```

## License

MIT, see [LICENSE](../LICENSE).
