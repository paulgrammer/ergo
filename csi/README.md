# CSI Application

Gives Ergo nodes block and file volumes from any [CSI](https://github.com/container-storage-interface/spec) storage plugin: cloud disks (EBS, Persistent Disk, Azure Disk), Ceph, NFS, local volumes, and the others. The application is the **container orchestrator** of CSI, the part Kubernetes plays: it talks gRPC to existing plugins over their unix sockets. You don't write a plugin; you run one, and the nodes create, mount and unmount its volumes.

The roles follow Ergo's [owning resources](https://docs.ergo.services/basics/application#owning-resources):

- The **controller node** runs the controller plugin and holds the credentials. It keeps the **volume registry**: every volume by name, with its ID in the storage system, its capabilities and who has it mounted. The registry is persisted, so a restart loses nothing.
- **Nodes** with a node plugin mount volumes after **claiming** them from the controller node. The controller node checks who may (the volume's `Access`), how (its access mode against the claims already made) and where (its topology against the node's), and attaches the volume to the node when the plugin needs it.
- One node can be both.

## Installation

```bash
go get github.com/paulgrammer/ergo/csi
```

The application uses the [cri application](../cri), for plugins run from an image (`Plugin.Image`). Until `cri/v0.1.0` is tagged, this module requires `github.com/paulgrammer/ergo/cri v0.0.0` with `replace github.com/paulgrammer/ergo/cri => ../cri`, and so do the examples. Tag cri before releasing csi, then drop the replace.

## Starting

On the **controller** node, the plugin's controller service, and a volume created at start:

```go
import (
    "ergo.services/ergo"
    "ergo.services/ergo/gen"
    "github.com/paulgrammer/ergo/csi"
)

func main() {
    options := gen.NodeOptions{
        Applications: []gen.ApplicationBehavior{
            csi.CreateApp(csi.Options{
                Plugins: []csi.Plugin{{Name: "ebs", Endpoint: "/run/csi/ebs.sock"}},
                Volumes: []csi.Volume{{
                    Name:        "db",
                    Plugin:      "ebs",
                    CapacityMin: 20 << 30,
                    Capabilities: []csi.Capability{{AccessMode: csi.SingleNodeWriter, FSType: "ext4"}},
                    Parameters:  map[string]string{"type": "gp3"},
                    Topology:    []map[string]string{{"topology.ebs.csi.aws.com/zone": "eu-west-1a"}},
                    // Node names (regexps) that may mount it.
                    Access: &csi.Access{Write: []string{"^db@"}},
                }},
            }),
        },
    }
    options.Network.Acceptors = []gen.AcceptorOptions{{Host: "0.0.0.0", Port: gen.DefaultPort}}

    node, _ := ergo.StartNode("controller@controller", options)
    node.Wait()
}
```

On a **worker** node, the plugin's node service, and the controller node to claim volumes from:

```go
csi.CreateApp(csi.Options{
    Plugins:    []csi.Plugin{{Name: "ebs", Endpoint: "/run/csi/ebs.sock"}},
    Controller: "controller@controller",
})
```

A plugin has the same `Name` on every node: a volume names its plugin, and a node mounts it with its own plugin of that name.

The application can also run the plugin itself. It starts the `Command`, and starts it again if it exits:

```go
csi.Plugin{
    Name:     "hostpath",
    Endpoint: "/run/csi/hostpath.sock",
    Command:  []string{"/usr/local/bin/hostpathplugin", "--endpoint=unix:///run/csi/hostpath.sock", "--nodeid=node1"},
    Env:      []string{"LOG_LEVEL=info"},
}
```

Leave `Command` empty for a plugin started some other way, such as a container or a systemd unit. With `Command`, the plugin lives in the node's own container and sees the same paths, so no mount propagation is needed: see [`examples/selfcontained`](examples/selfcontained).

## Using from actors

Volumes, through the controller node (from any node running the application):

```go
info, err := csi.Create(process, csi.Volume{Name: "cache", Plugin: "ebs", CapacityMin: 5 << 30})
info, err = csi.Register(process, csi.Volume{Name: "legacy", Plugin: "ebs", ExternalID: "vol-0abc"}) // exists already
volumes, err := csi.List(process)                // with their claims
info, err = csi.Expand(process, "cache", 10<<30, 0)
err = csi.Deregister(process, "legacy")          // forget it, leave it in the storage system
err = csi.Delete(process, "cache")               // delete it from the storage system

snap, err := csi.CreateSnapshot(process, "db", "db-daily", nil)
snaps, err := csi.ListSnapshots(process, "ebs", "db")
err = csi.DeleteSnapshot(process, "ebs", snap.ID, nil)
_, err = csi.Create(process, csi.Volume{Name: "db-copy", Plugin: "ebs", FromSnapshot: snap.ID})
```

`Create` uses the volume's name as the name the plugin creates it with, so asking again, or retrying after a failure, gives the same volume. `Delete` and `Deregister` are refused while the volume is mounted anywhere. Operations on one volume run one at a time, in the order they came.

Mounts, on this node or another:

```go
info, err := csi.Mount(process, "db", "/srv/db", false)            // read-write
info, err = csi.MountOn(process, "db@db-1", "db", "/srv/db", false) // on another node
mounts, err := csi.ListMounts(process)
err = csi.Unmount(process, "db", "/srv/db")
err = csi.UnmountOn(process, "db@db-1", "db", "/srv/db")
```

A mount:

1. claims the volume from the controller node, which calls `ControllerPublishVolume` the first time the node claims it, if the plugin attaches volumes (`PUBLISH_UNPUBLISH_VOLUME`);
2. calls `NodeStageVolume` into `StateDir/staging/<plugin>/<volume>`, if the plugin stages volumes (`STAGE_UNSTAGE_VOLUME`) and the volume isn't staged on the node yet;
3. calls `NodePublishVolume` at the target.

`Unmount` does the reverse: the volume is unstaged when its last target on the node goes, and detached when the node's last claim does. A step that fails undoes the ones before it. A claim the controller node can't take back right away (it's unreachable, or the plugin fails) is given back later: the mount shows as `releasing` until then.

The mount table is persisted. When the application starts again, mounts whose target is gone are unpublished, unstaged and released; the others are kept.

Plugins and events:

```go
plugins, err := csi.Plugins(process)          // what each plugin is, what it can do, and whether it answers
plugins, err = csi.PluginsOn(process, "db@db-1")

mounts, err := csi.Monitor(process)           // then, in HandleEvent:
func (a *MyActor) HandleEvent(ev gen.MessageEvent) error {
    switch e := ev.Message.(type) {
    case csi.VolumeMounted:   // e.Info: MountInfo
    case csi.VolumeUnmounted:
    case csi.PluginUp:        // e.Info: PluginInfo
    case csi.PluginDown:
    }
    return nil
}
```

## Access modes

A volume's `Capabilities` say how it may be used. A mount takes the first one that allows it, against the claims already made:

| Access mode | Allows |
|---|---|
| `single-node-writer` | one node at a time, read-write, at any number of targets |
| `single-node-reader-only` | one node at a time, read-only |
| `single-node-single-writer` | one node at a time, with one read-write target |
| `single-node-multi-writer` | one node at a time, with any number of writers |
| `multi-node-reader-only` | any number of nodes, read-only |
| `multi-node-single-writer` | any number of nodes, one of them read-write |
| `multi-node-multi-writer` | any number of nodes, read-write |

A `Capability` is either a file system (`FSType`, `MountFlags`) or a raw block device (`Block`, and the target is then a file). The default is one `single-node-writer` file system.

## Who may do what

- `Volume.Access` lists, as regexps on node names, which nodes may mount the volume **read-only** (`Read`) and which also **read-write** (`Write`). With no `Access`, every node that can reach the controller node may. The controller node itself always may.
- `Options.ManageFrom` lists the other nodes that may manage volumes on the controller node (`Create`, `Register`, `Deregister`, `Delete`, `Expand`, the snapshots), and mount, unmount and list mounts on a node (`MountOn`, `UnmountOn`, `ListMountsOn`). Nil means every node; an empty list means none.
- Topology: a volume with a topology (where the plugin says it can be reached, or `Volume.Topology` for one registered) is only mounted on nodes whose plugin reports a matching topology (`NodeGetInfo`).

A refused request fails with an error that says why: the node `may not` mount, the volume `is not reachable from` the node, or the access mode it breaks.

## Secrets

`Volume.Secrets` are passed to every plugin call about the volume: create, publish, stage, expand, delete. They are kept in the registry (the file store writes them with mode 0600), and sent to the nodes that mount the volume, over the Ergo connection: use TLS between nodes when secrets matter.

To keep them out of the code, read them from the [`secrets`](../secrets) application at start:

```go
func (a *Admin) Init(args ...any) error {
    // A secret's Data is a plain map, as CSI secrets are: here
    // {"userID": "admin", "userKey": "..."}.
    s, err := secrets.Get(a, "ceph-admin")
    if err != nil {
        return err
    }
    _, err = csi.Create(a, csi.Volume{Name: "media", Plugin: "ceph", Secrets: s.Data})
    return err
}
```

Volumes in `Options.Volumes` take their secrets from Options, also for a volume the registry has already: a restart with new secrets uses them.

## Processes

| Process | Role |
|---|---|
| `csi_sup` | Supervisor (one-for-one, transient) |
| `csi_node` | Owns the node's mounts: claims, stages and publishes; answers `Mount`/`Unmount`/`ListMounts` and `Plugins`; publishes the `csi` event |
| `csi_plugin_<name>` | One per plugin: starts its `Command` or has cri run its `Image`, keeps the gRPC connection, identifies the plugin and probes it every `ProbeInterval` |
| `csi_controller` | On the controller node: the volume registry, the controller plugin calls and the claims |
| `csi_radar` | Reports to the radar application, when `Options.Radar` is set (see Health and metrics) |

Plugin calls run in goroutines, so the actors keep answering while a slow storage system takes its time. The application is permanent: if its actors can't be kept up, the node stops.

## Options

| Option | Default | Description |
|---|---|---|
| Plugins | none | CSI plugins on this node: `Name`, `Endpoint` (the unix socket), and optionally `Command` and `Env` to start it, or `Image`, `Args`, `Env` and `Paths` to run it in a container (see Plugins from images) |
| Volumes | none | Volumes created, or registered if they have an `ExternalID`, at start on the controller node; those that exist are left alone |
| StateDir | `/var/lib/ergo-csi` | Staging directories, and the registry and mount table (`volumes.json`, `mounts.json`) unless `Store` is set. Plugins that stage must see it at the same path. |
| Store | a FileStore in StateDir | Where the registry and the mount table are kept: `NewFileStore(dir)`, `NewMemoryStore()`, or your own |
| Controller | this node | The node that keeps the registry. Workers set it; the controller node leaves it empty. |
| ManageFrom | every node | Node names (regexps) that may manage volumes and mounts here from other nodes. Empty: none. |
| ProbeInterval | 10s | How often each plugin is probed |
| RetryInterval | 5s | Wait before trying again: a plugin that is down, a plugin command that exited, a volume from Options that couldn't be created, a claim not yet given back |
| CallTimeout | 1m | Bound on each plugin call |
| Radar / RadarInterval | false / 2s | Report health and metrics to the radar application (see Health and metrics) |

| Volume | Description |
|---|---|
| Name | Identifies the volume, and is the name the plugin creates it with |
| Plugin | The plugin's `Name` |
| ExternalID | Register a volume that exists, by its ID, instead of creating one |
| CapacityMin / CapacityMax | Size bounds in bytes for a volume created (0: none) |
| Capabilities | Access mode, and file system (`FSType`, `MountFlags`) or `Block`. Default: single-node-writer file system. |
| Parameters | Passed to the plugin on create (disk type, pool, ...) |
| Secrets | Passed to every plugin call about the volume |
| Context | Passed to the node calls; the plugin's own context from create is added |
| Topology | Where the volume must be reachable (segments, such as `{"zone": "a"}`) |
| FromSnapshot | Create the volume from a snapshot ID |
| Access | Node names (regexps) that may mount it `Read` (read-only) and `Write`. Nil: every node. |

## Health and metrics

With `Radar: true`, the plugins, volumes and mounts are reported to the [radar application](https://docs.ergo.services/extra-library/applications/radar), which must run on the node too, listed before csi:

```go
Applications: []gen.ApplicationBehavior{
    radar.CreateApp(radar.Options{Port: 9090}),
    csi.CreateApp(csi.Options{Radar: true, ...}),
}
```

- **Readiness:** each plugin is a signal, `csi_<name>`, down while its probe fails, so `/health/ready` answers 503 until every plugin answers.
- **Metrics** on `/metrics`, each with radar's `node` label:

| Metric | Type | What |
|---|---|---|
| `csi_plugin_healthy{plugin}` | gauge | 1 while the plugin answers its probe |
| `csi_volumes` | gauge | Volumes in the registry (controller node) |
| `csi_claims` | gauge | Claims on them (controller node) |
| `csi_mounts` | gauge | Volumes mounted on the node, by target |
| `csi_calls_total{method,result}` | counter | Calls to the plugins on the node; `result` is `ok` or the gRPC code, like `Internal` or `NotFound` |

## Running the plugins

Plugins mount, so they run as root, or in a privileged container. The node and the plugin must see the same paths: the socket, `StateDir` (for staging) and the mount targets. In containers, share those directories, with `rshared` mount propagation for the plugin's container, so its mounts show in the node's. Or start the plugin with `Command` in the node's own container, as the integration test does, or have the application run its image with `Image` (see Plugins from images).

## Plugins from images

CSI drivers ship as container images, which Kubernetes runs on each node as a DaemonSet. With `Plugin.Image`, the application does the same through the [cri application](../cri), which must run on the node too, listed before csi (csi depends on it when a plugin has an `Image`):

```go
Applications: []gen.ApplicationBehavior{
    cri.CreateApp(cri.Options{}),   // containerd's socket by default
    csi.CreateApp(csi.Options{
        Plugins: []csi.Plugin{{
            Name:     "hostpath",
            Endpoint: "/run/csi/hostpath.sock",
            Image:    "registry.k8s.io/sig-storage/hostpathplugin:v1.15.0",
            Args:     []string{"--endpoint=unix:///run/csi/hostpath.sock", "--nodeid=node1", "--statedir=/var/lib/csi-hostpath"},
            Paths:    []string{"/mnt", "/var/lib/csi-hostpath"},
        }},
    }),
}
```

The plugin's actor has cri run the pod `csi-plugin-<name>`, kept running (restart policy `Always`), on the host's network and process namespaces, with one privileged container from `Image`, given `Args` and `Env`. The container sees these host directories at the same paths, with mounts propagating both ways (`rshared`), so that what the plugin mounts shows on the node:

- the socket's directory, where the plugin listens and the node connects;
- `StateDir`, where volumes are staged;
- each of `Paths`: the directories mount targets live in, and any the plugin keeps its state in, so that it survives the container;

and the host's `/dev`, with host mounts propagating into the container. The actor follows cri's events: the pod's container exiting and starting again (cri restarts it), and the pod run again if it is stopped or removed behind its back, or after the runtime comes back. It probes the socket as for any plugin. The pod is removed when the application stops; after a crash of the actor, the actor started again finds it running.

Since the plugin sees only those directories, a mount with a plugin run from an image is refused unless its target is inside `StateDir` or one of `Paths`, with an error that says to add a directory holding the target to the plugin's `Paths`. A read-only mount is made read-only on the node too: the plugin's container makes its own copy of the mount read-only, and the copy that propagates to the node keeps only the mount.

`Image` and `Command` don't go together. The node and the runtime must share a mount namespace whose mounts are shared (`mount --make-rshared /`, as systemd does at boot): run the node on the host, or with the runtime in the node's own privileged container, as the integration test and [`examples/image`](examples/image) do.

## Tests

```bash
go test ./...                                             # anywhere: a fake CSI driver on a unix socket, real Ergo nodes
docker compose -f test/docker-compose.yml run --rm test  # the CSI hostpath driver for real, as a Command, then from its image with containerd, in a privileged container
```

## Examples

[`examples/hostpath`](examples/hostpath) shares a volume of the CSI hostpath driver between two workers, one after the other. The `controller` creates the volume. `worker-a` mounts it, writes a file and unmounts it. `worker-b` is refused while worker-a has the volume (it is single-node-writer), then mounts it and reads the file back. [`examples/selfcontained`](examples/selfcontained) is one node with the plugin inside it: the application starts the hostpath driver as the plugin's `Command`, creates a volume, mounts it, writes a file, mounts it again read-only to read the file back, and deletes it. Nothing else runs; there is no driver container. [`examples/image`](examples/image) does the same with the driver's official image instead of a copied binary: the cri application has containerd, in the node's container, run it as the plugin's `Image`. The examples are one Go module, in [`examples/`](examples), that uses this one.

```bash
cd examples/hostpath && docker compose up --build
cd examples/selfcontained && docker compose up --build
cd examples/image && docker compose up --build && docker compose down -v
```

## License

MIT, see [LICENSE](../LICENSE).
