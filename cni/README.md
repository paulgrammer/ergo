# CNI Application

Makes the Ergo cluster the pod network of its nodes, the part flannel or Calico play in Kubernetes. With the [cri application](../cri), containerd or CRI-O runs pods and sets up their network with the CNI configuration in `/etc/cni/net.d`, but that network ends at the node. With this application:

- each node gets a **pod subnet** of its own, cut from `ClusterCIDR` and handed out through a [raft](../raft) group, so no two nodes ever get the same one;
- the application writes the **CNI configuration** that gives the node's pods addresses from that subnet;
- [nebula](../nebula) or [tailscale](../tailscale) routes every node's subnet to it, so **pods on any two nodes reach each other by address**, across NAT and networks that can't reach each other, and see each other's own addresses.

It runs on Linux. Elsewhere the application refuses to start, with an error that says so.

## Installation

```bash
go get github.com/paulgrammer/ergo/cni
```

It uses the raft, nebula and tailscale modules of this repository, and its tests use cri. Until `raft/v0.1.0`, `cri/v0.1.0` and new `nebula` and `tailscale` tags (with `nebula.SetUnsafeNetworks` and `tailscale.AdvertiseRoutes`) exist, `go.mod` requires them at `v0.0.0` with `replace` to the directories next to it, as the examples do. The replaces go once the tags exist.

## Starting

Every node of the pod network runs raft (a group holding the leases), the backend, cri and cni. Over nebula:

```go
import (
    "net/netip"

    "ergo.services/ergo"
    "ergo.services/ergo/gen"
    "github.com/paulgrammer/ergo/cni"
    "github.com/paulgrammer/ergo/cri"
    "github.com/paulgrammer/ergo/nebula"
    "github.com/paulgrammer/ergo/raft"
)

func main() {
    hub := gen.Atom("hub@hub")
    options := gen.NodeOptions{
        Applications: []gen.ApplicationBehavior{
            nebula.CreateApp(nebula.Options{Enrollment: &nebula.Enrollment{
                Signers:      []gen.Atom{hub},
                RouteMembers: true, // Ergo between the nodes goes over Nebula
                RouteUnsafe:  true, // and so do the other nodes' pod subnets
            }}),
            raft.CreateApp(raft.Options{
                Groups: []raft.Group{{Name: "pods", Peers: []gen.Atom{"hub@hub", "w1@w1", "w2@w2"}}},
                Dir:    "/var/lib/raft",
            }),
            cri.CreateApp(cri.Options{}),
            cni.CreateApp(cni.Options{
                Group:       "pods",
                ClusterCIDR: netip.MustParsePrefix("10.244.0.0/16"),
                Backend:     cni.BackendNebula,
            }),
        },
    }
    options.Network.Acceptors = []gen.AcceptorOptions{{Host: "0.0.0.0", Port: gen.DefaultPort}}
    node, _ := ergo.StartNode("w1@w1", options)
    node.Wait()
}
```

The signer allows the pod subnets in certificates:

```go
nebula.AuthorityOptions{
    Network:        netip.MustParsePrefix("100.64.0.0/24"),
    UnsafeNetworks: []netip.Prefix{netip.MustParsePrefix("10.244.0.0/16")}, // ClusterCIDR
}
```

Over tailscale, the node runs Tailscale on a tun device, as a subnet router:

```go
tailscale.CreateApp(tailscale.Options{
    AuthKey:      key,
    ControlURL:   "https://headscale.example.com",
    Tun:          true, // forwarding to a subnet happens in the kernel
    AcceptRoutes: true, // the other nodes' pod subnets
    NoSNAT:       true, // pods see each other's own addresses
    RoutePeers:   true,
}),
cni.CreateApp(cni.Options{Group: "pods", ClusterCIDR: netip.MustParsePrefix("10.244.0.0/16"), Backend: cni.BackendTailscale}),
```

The control server must approve the routes. With Headscale, an `autoApprovers` entry in its policy does it:

```json
{
  "autoApprovers": {"routes": {"10.244.0.0/16": ["cni@"]}},
  "acls": [{"action": "accept", "src": ["*"], "dst": ["*:*"]}]
}
```

`cni@` is the Headscale user the nodes log in as (or a tag they are given). With Tailscale's own control server, the same goes in the tailnet policy file.

The application depends on `raft` and on `nebula` or `tailscale` (and on `radar` with `Options.Radar`): list them before it. The node needs `CAP_NET_ADMIN`, the bridge, host-local and portmap plugins in `BinDir`, and must be allowed to turn on IPv4 forwarding (in a container, set the sysctl `net.ipv4.ip_forward=1`, or run it privileged).

## Using from actors

```go
lease, err := cni.Subnet(process)               // this node's: lease.Subnet, lease.Since; waits for one
lease, err = cni.SubnetOn(process, "w2@w2")     // another node's, over the Ergo network
leases, err := cni.Leases(process)              // every node's, read from the raft group
err = cni.Release(process, "w3@w3")             // free the subnet of a node gone for good
info, err := cni.GetInfo(process)               // Lease, Ready, Reason; GetInfoOn for another node
info, err = cni.Monitor(process)                // and subscribe to the event
```

The event, `cni` on each node, carries:

| Message | When |
|---|---|
| `SubnetAssigned{Lease}` | The node got its subnet: the one it held before, or a new one |
| `NetworkReady{Lease}` | The configuration is written and the backend routes the subnet here: pods started from now on reach the other nodes' pods |
| `NetworkDown{Reason}` | The network isn't ready, or stopped being: no leader in the raft group, the subnets ran out, a plugin is missing, the backend doesn't carry the subnet yet. The application keeps trying |

Errors: `ErrNotRunning` (no application on that node), `ErrNoSubnet` (`Subnet` got none in time), `ErrExhausted` (every subnet is taken; also the reason in `NetworkDown`), `ErrNotFound` (`Release` of a node with none).

`Release` is for a node that won't come back. A node that still runs the application claims a subnet again, so stop it first. A node can't release its own.

## How it works

### Leases

The leases live in the raft group's built-in key-value store:

| Key | Value |
|---|---|
| `cni/subnets/<subnet>` | the node holding it |
| `cni/nodes/<node>` | the node's lease: its subnet and since when (JSON) |

The `cni_lease` actor claims the node's subnet once the group has a leader:

1. A node that holds a subnet already (its `cni/nodes/` key, and the subnet's key naming it) keeps it: a node that restarts gets the same subnet back.
2. Otherwise it goes through the subnets of `ClusterCIDR` in order, and claims the first free one with `CompareAndSwap` at revision 0, which creates the key only if it doesn't exist yet. Of several nodes racing for a subnet, one wins; the others count a conflict and move on to the next. Then it writes its `cni/nodes/` key. A node stopped between the two finds its subnet key and writes the node key then.
3. It publishes `SubnetAssigned` and hands the lease to the network actor.

It follows the keys under `cni/` with `raft.Watch`. A write that takes its subnet away (`Release`, or a write by hand) makes it claim again.

### The network

The `cni_net` actor, once there is a lease:

1. Checks that `BinDir` holds the bridge, host-local and portmap plugins.
2. Writes `ConfDir/05-ergo.conflist`, atomically (a temporary file renamed), so the runtime never reads half of it. The name sorts before the usual `10-*.conflist`, and runtimes take the first:

   ```json
   {
     "cniVersion": "1.0.0",
     "name": "ergo",
     "plugins": [
       {
         "type": "bridge", "bridge": "ergo0", "isGateway": true, "ipMasq": false, "hairpinMode": true, "mtu": 1280,
         "ipam": {"type": "host-local", "ranges": [[{"subnet": "10.244.3.0/24", "gateway": "10.244.3.1"}]], "routes": [{"dst": "0.0.0.0/0"}]}
       },
       {"type": "portmap", "capabilities": {"portMappings": true}}
     ]
   }
   ```

3. Turns on IPv4 forwarding.
4. Unless `NoMasquerade`, adds an nftables rule, in a table of its own (`ergo_cni`), over netlink (no `iptables` binary): `ip saddr <subnet> ip daddr != <ClusterCIDR> masquerade`. Pods reach the outside world with the node's address; traffic between pods keeps theirs. The bridge plugin's own `ipMasq` is off for that reason.
5. Hands the subnet to the backend, and waits until the backend carries it:
   - **nebula**: `nebula.SetUnsafeNetworks(process, [subnet])`. The node renews its certificate with the subnet as an unsafe network, applied in place, and the signer's membership tells the other members, which route it through this node (`RouteUnsafe`). Ready when `nebula.GetInfo` shows the certificate carries it.
   - **tailscale**: `tailscale.AdvertiseRoutes(process, [subnet])`. Ready when the control server has approved the route (`tailscale.Info.Routes`). The other nodes route it to their tun device (`AcceptRoutes`).
6. Publishes `NetworkReady`, and checks it all again every `CheckInterval`: a configuration removed is written again, and a backend that lost the subnet is given it again.

When the application stops, the rule and the configuration are removed (as far as they can be). The lease stays: the node gets the same subnet when it comes back.

### What the backends need

| | nebula | tailscale |
|---|---|---|
| Every node | `Enrollment.RouteUnsafe` (and `RouteMembers`, so Ergo between nodes on different networks goes over Nebula) | `Tun`, `AcceptRoutes`, `NoSNAT` |
| The control side | the signer's `AuthorityOptions.UnsafeNetworks` holds `ClusterCIDR` | the control server approves routes in `ClusterCIDR` (Headscale: `autoApprovers`) |
| `ClusterCIDR` | must not overlap the Nebula network (checked) | must not overlap the tailnet's `100.64.0.0/10` |
| Firewall | the default `AllowAll()`; with your own, `LocalCIDR` on the rules for pod traffic, inbound and outbound | the ACLs must allow the pod subnets |

The application owns the node's unsafe networks (nebula) or advertised routes (tailscale): it sets them to the node's subnet alone. `Gateway` isn't needed on nebula members: the application turns forwarding on.

## Processes

| Process | Role |
|---|---|
| `cni_sup` | Supervisor (one-for-one, transient) |
| `cni_lease` | Claims and keeps the node's subnet in the raft group, follows the leases, answers the helpers, publishes the event |
| `cni_net` | Writes the configuration, sets up forwarding and masquerading, hands the subnet to the backend, checks it |
| `cni_radar` | Reports to the radar application, with `Options.Radar` |

The application is permanent: if its actors can't be kept up, the node stops.

## Options

| Option | Default | Description |
|---|---|---|
| Group | required | The raft group (built-in key-value store) holding the leases. The same on every node |
| ClusterCIDR | required | Every pod address comes from it, e.g. `10.244.0.0/16`. IPv4 |
| SubnetBits | 24 | Each node's subnet: a /24, 254 pods. At most 65536 subnets |
| Backend | required | `BackendNebula` or `BackendTailscale` |
| ConfDir | `/etc/cni/net.d` | Where `05-ergo.conflist` is written |
| BinDir | `/opt/cni/bin` | Must hold bridge, host-local and portmap |
| Bridge | `ergo0` | The pods' bridge |
| MTU | 1280 | The pods' interface MTU: fits through tailscale's tun device (1280) and nebula's (1300) |
| NoMasquerade | false | Keep the pods' addresses on traffic leaving `ClusterCIDR` too |
| RetryInterval | 2s | Wait before claiming again, or setting the network up again |
| CheckInterval | 10s | How often a ready network is checked |
| Radar / RadarInterval | false / 2s | Report health and metrics to the radar application |

## Health and metrics

With `Radar: true`, the network is reported to the [radar application](https://docs.ergo.services/extra-library/applications/radar), which must run on the node too, listed before cni:

- **Readiness:** the signal `cni_network`, up while the network is ready.
- **Metrics** on `/metrics`, each with radar's `node` label:

| Metric | Type | What |
|---|---|---|
| `cni_leases` | gauge | Nodes holding a subnet, in the group |
| `cni_free_subnets` | gauge | Subnets of `ClusterCIDR` no node holds |
| `cni_lease_conflicts_total` | counter | Subnets another node claimed first, as this one claimed its own |

## Limitations

- IPv4 only.
- A node's subnet is fixed for as long as it holds it: there is no moving pods between subnets, and no growing a subnet.
- Kubernetes network policies and services are not part of it: pods reach each other by address.
- A pod's DNS is the node's (the runtime copies the host's `resolv.conf`).

## Tests

```bash
go test -race ./...
```

The unit tests run a real three-node raft group in one process, with the backend and the host's network setup faked: nodes starting together race for subnets and end up with distinct ones, many claims at once over a small range never take a subnet twice, a restarted node keeps its subnet, `Release` frees one, the subnets run out, the configuration matches `testdata/05-ergo.conflist`, the backend gets the node's subnet, and radar sees the network.

The integration tests (`integration && linux`) run in Docker, each with two workers on networks that can't reach each other. Each worker runs containerd, runc and the CNI plugins, and an Ergo node with raft, cri, cni and the backend, and a busybox pod. The first worker's pod pings the second's by address, and each fetches a page from the other that says the address the request came from: the pod's own.

```bash
# nebula: a hub (signer, lighthouse, relay) on both networks
docker compose -f test/docker-compose.yml up --build --exit-code-from w1
docker compose -f test/docker-compose.yml down -v

# tailscale: Headscale on both networks, approving the subnets
docker compose -f test/tailscale/docker-compose.yml up --build --exit-code-from w1
docker compose -f test/tailscale/docker-compose.yml down -v
```

## Examples

- [`examples/nebula`](examples/nebula): a hub and two workers on networks that can't reach each other. Each worker runs an nginx pod, and every 5s each pod curls the other's by address.
- [`examples/tailscale`](examples/tailscale): the same with three workers over Headscale.

## License

MIT, see [LICENSE](../LICENSE).
