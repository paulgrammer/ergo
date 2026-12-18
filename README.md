# Ergo applications

Applications for [Ergo Framework](https://ergo.services) nodes. Each one is loaded into a node like any Ergo application, runs as actors inside the node process, and is used from other actors, on the same node or on others, through plain Go functions. Most of them embed what they need as a Go library, so there is no sidecar or extra daemon to run.

Every directory is its own Go module, `github.com/paulgrammer/ergo/<name>`, with a README, tests and runnable examples.

## Applications

### Networking

| Application | What it does |
|---|---|
| [nebula](nebula) | Embeds [Nebula](https://github.com/slackhq/nebula) in the node: an overlay network for nodes on different networks, behind NAT or in different clouds. Enrollment, certificate renewal and membership happen over Ergo, and unsafe routes reach networks without Nebula. |
| [tailscale](tailscale) | Joins the node to a [Tailscale](https://tailscale.com) or [Headscale](https://headscale.net) tailnet, routes Ergo connections over it, and advertises and accepts subnet routes. |
| [dns](dns) | A DNS server in the node, so programs that don't speak Ergo find nodes and services by name, with SRV records and health checks. |
| [cni](cni) | A pod network across nodes, the part flannel or Calico play in Kubernetes. Each node claims a pod subnet through raft, and the subnets are routed over nebula or tailscale. |

### State and storage

| Application | What it does |
|---|---|
| [raft](raft) | Replicated state with [Raft](https://raft.github.io): your own state machine, or a built-in key-value store with compare-and-swap and watch events. |
| [rclone](rclone) | Storage through [rclone](https://rclone.org) as a library: S3, GCS, Azure Blob, SFTP and the rest, used directly or mounted with FUSE. |
| [csi](csi) | Block and file volumes from any [CSI](https://github.com/container-storage-interface/spec) plugin: a controller node keeps the volume registry, and nodes claim and mount volumes. Plugins can run from an image through cri. |
| [secrets](secrets) | Secrets from Vault, OpenBao, a cloud secret manager or an age-encrypted file. Only the owner node holds the credentials; other nodes ask by name. |

### Running things

| Application | What it does |
|---|---|
| [exec](exec) | Commands and interactive shells on nodes, for processes on other nodes, with access lists and flow control. With cri, also in containers. |
| [cri](cri) | Pods through containerd or CRI-O over the Kubernetes CRI: images, restarts, logs and exec, like a small kubelet. |

## How they fit together

They are independent, and each works on its own. Some build on others:

```mermaid
graph LR
    csi -- "Plugin.Image" --> cri
    exec -- "Cmd.Image, Cmd.Container" --> cri
    cni -- "subnet leases" --> raft
    cni -- "routes between nodes" --> nebula
    cni -- "routes between nodes" --> tailscale
    dns -. "overlay addresses" .-> nebula
    dns -. "overlay addresses" .-> tailscale
```

Together, cri, cni, raft and nebula or tailscale run containers on any node and let pods on any two nodes reach each other by address, even across NAT. Add csi for volumes and exec for shells in them.

Most applications can report to the radar application (`ergo.services/application/radar`) with `Radar: true`: readiness signals and Prometheus metrics.

## Using one

```bash
go get github.com/paulgrammer/ergo/rclone
```

```go
options := gen.NodeOptions{
    Applications: []gen.ApplicationBehavior{
        rclone.CreateApp(rclone.Options{ /* ... */ }),
    },
}
node, err := ergo.StartNode("storage@localhost", options)
```

Each application's README covers its options, the functions actors call, its events, and its examples.

## Development

Each module is tested on its own:

```bash
cd raft && go test -race ./...
```

Integration tests that need Docker or Linux (containerd, FUSE, real CSI drivers, overlay networks) are behind the `integration` build tag, with a `test/docker-compose.yml` in the module. The examples are a separate module in each application's `examples/` directory, with a docker-compose file per example.

csi, exec and cni use cri, raft, nebula and tailscale through `replace` lines pointing at the local directories, until those modules are tagged.

## License

MIT, see [LICENSE](LICENSE).
