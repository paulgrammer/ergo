# Tailscale Application

Ergo nodes talk over direct TCP connections. So two nodes on different networks, behind NAT or in different clouds can't reach each other. The [nebula application](../nebula) solves this with a Nebula network the cluster runs itself. This one does it with [Tailscale](https://tailscale.com): the node joins a tailnet run by Tailscale, or by a [Headscale](https://headscale.net) server of your own.

Tailscale runs **in the node process**, through [tsnet](https://pkg.go.dev/tailscale.com/tsnet). There is no `tailscaled`, no sidecar and no `tailscale up`:

- **Login with a key.** The node logs in with a pre-auth key and keeps its identity in a state directory, or nowhere if it is ephemeral.
- **Discovery.** Every node says which Ergo node it runs on a port that exists only on the tailnet. Each node watches the tailnet for peers and asks the new ones, so the cluster needs no list of names or addresses.
- **Ergo over Tailscale.** With `RoutePeers`, every node gets a static route to every other node it found, so their Ergo connections run inside the tailnet.
- **No privileges by default.** Tailscale runs in userspace and Ergo reaches it through forwarders on 127.0.0.1. With `Tun`, it uses a real interface (Linux) that every program on the host can use.
- **State as an event.** Actors can `Monitor` or `Link` to Tailscale and get `MessageUp` and `MessageDown`. The Ergo nodes found are published as an event too.

## Installation

```bash
go get github.com/paulgrammer/ergo/tailscale
```

## Starting

Load and start the application on every node, with a pre-auth key from the [admin console](https://login.tailscale.com/admin/settings/keys) or from `headscale preauthkeys create`:

```go
import (
    "os"

    "ergo.services/ergo"
    "ergo.services/ergo/gen"
    "github.com/paulgrammer/ergo/tailscale"
)

func main() {
    options := gen.NodeOptions{
        Applications: []gen.ApplicationBehavior{
            tailscale.CreateApp(tailscale.Options{
                AuthKey:    os.Getenv("TS_AUTHKEY"),
                ControlURL: "https://headscale.example.com", // leave empty for Tailscale's
                RoutePeers: true,                            // Ergo to the other nodes goes over Tailscale
            }),
            // your applications
        },
    }
    options.Network.Acceptors = []gen.AcceptorOptions{{Host: "0.0.0.0", Port: gen.DefaultPort}}

    node, _ := ergo.StartNode("worker1@host1", options)
    node.Wait()
}
```

From then on, an Ergo call from one node to another, `process.Call(gen.ProcessID{Name: "pong", Node: "worker2@host2"}, ...)`, travels inside the tailnet. It goes directly when Tailscale can punch through, and is relayed by DERP when it can't.

There is nothing to route by hand, not even to reach the control server: the node only needs HTTPS to it and UDP out.

### Userspace or tun

| | Userspace (default) | `Tun: true` |
|---|---|---|
| Privileges | none | `CAP_NET_ADMIN`, and `/dev/net/tun` in a container |
| Platforms | any | Linux |
| Ergo to peers | a route to a forwarder on 127.0.0.1, which dials the peer over Tailscale | a route to the peer's tailnet address |
| Ergo from peers | Tailscale forwards the tailnet's Ergo port to the local acceptor | the acceptor is reached on the tun interface: bind it to `0.0.0.0` |
| Other programs | through `Dial`, `Listen` and `HTTPClient` | any program, on the tailnet addresses |

In tun mode the application puts the node's addresses on the interface (`tailscale0` by default) and routes `100.64.0.0/10` and `fd7a:115c:a1e0::/48` to it. Removing the interface when Tailscale stops removes both.

### How peers are found

Each node answers on `IdentityPort` (`DefaultIdentityPort`, 11250) on the tailnet only. The answer is its Ergo node name, its acceptor port and whether that uses TLS, taken from the node's first acceptor or from `ErgoPort`.

The router watches the tailnet's peers. Every peer not yet known is asked, and one that doesn't answer is asked again after 1s, 2s, 4s and so on, up to `DiscoveryInterval`. Peers are also re-read every `DiscoveryInterval`, in case a change was missed. A peer that answers gets an Ergo route with `RoutePeers`. The route goes when the peer leaves the tailnet or changes address.

`PeerTags` restricts this to the tailnet nodes with one of the given ACL tags, for a tailnet shared with laptops and phones. The ACLs must let the nodes reach each other on `IdentityPort` and on their Ergo ports.

### Static routes

`Routes` add Ergo routes to hosts you name, while Tailscale is up:

```go
tailscale.Options{
    Routes: []tailscale.Route{{Match: "db@.*", Host: "100.101.102.103", Port: 15000}},
}
```

In userspace mode `Host` can also be a MagicDNS name. With `Tun`, use an address: the host's own resolver doesn't know MagicDNS.

### Subnet routes

A node can route a subnet behind it, as `tailscale up --advertise-routes` does. The [cni application](../cni) uses this for each node's pod subnet:

```go
tailscale.Options{
    Tun:             true,
    AcceptRoutes:    true, // reach the subnets the other nodes serve
    AdvertiseRoutes: []netip.Prefix{netip.MustParsePrefix("10.244.1.0/24")},
    NoSNAT:          true, // the subnet sees the real source addresses
}

// Or while the node runs:
err := tailscale.AdvertiseRoutes(process, []netip.Prefix{netip.MustParsePrefix("10.244.1.0/24")})
```

- It needs `Tun`: userspace mode can't forward to a subnet. IPv4 forwarding must be on (`net.ipv4.ip_forward=1`, a sysctl on a container).
- The control server must approve the routes. With Headscale, let it do so for the nodes with a tag:

  ```json
  // Headscale's policy file
  {
    "tagOwners": {"tag:ergo": []},
    "autoApprovers": {"routes": {"10.244.0.0/16": ["tag:ergo"]}},
    "acls": [{"action": "accept", "src": ["*"], "dst": ["*:*"]}]
  }
  ```

  and give the nodes `AdvertiseTags: []string{"tag:ergo"}` with a pre-auth key that may use the tag. `Info.Routes` lists the routes approved for this node; `MessageUp` is published again when they change.
- tsnet doesn't run tailscaled's router, so with `Tun` and `AcceptRoutes` the application routes the peers' approved subnets to the tun device itself, and removes the routes when they go.
- tsnet doesn't add tailscaled's SNAT rule either, so forwarded traffic keeps its source address with or without `NoSNAT`; set it anyway, so the control server and status show the intent.

## Using from actors

```go
func (a *MyActor) Init(args ...any) error {
    info, err := tailscale.Monitor(a) // current state + MessageUp/MessageDown from now on
    ...
}

func (a *MyActor) HandleEvent(ev gen.MessageEvent) error {
    switch m := ev.Message.(type) {
    case tailscale.MessageUp:
        // m.Info.Addrs: this node's tailnet addresses
    case tailscale.MessageDown:
        // m.Reason: logged out, key expired, the data plane went away
    }
    return nil
}
```

```go
tailscale.GetInfo(process)                  // this node's Info (hostname, MagicDNS name, addresses, tags, state)
tailscale.Lookup(process, node)             // another node's Info, over Ergo
tailscale.Peers(process)                    // the tailnet peers, with the Ergo node each runs and its path: direct or relayed
tailscale.Dial(ctx, process, "tcp", addr)   // a connection over the tailnet
tailscale.Listen(process, "tcp", ":8080")   // a listener on the tailnet only
tailscale.HTTPClient(process)               // an HTTP client over the tailnet
tailscale.Monitor(process) / Link           // subscribe to the state event
tailscale.PeersOn(node)                     // the node's PeerSet event, for MonitorEvent
tailscale.PeerAddrs(message)                // tailnet addresses by Ergo node from a PeerSet
```

The last two give the [dns application](../dns) the nodes' tailnet addresses, so programs reach each other over Tailscale by name:

```go
dns.CreateApp(dns.Options{
    Overlay: &dns.Overlay{Event: tailscale.PeersOn("worker1@host1"), Addrs: tailscale.PeerAddrs},
})
```

## Processes

| Process | Runs when | What it does |
|---|---|---|
| `tailscale_node` | always | Brings Tailscale up with tsnet, and retries every `RetryInterval` if it can't (a control server not up yet, say). Follows its state and publishes `MessageUp`/`MessageDown` to the `tailscale` event. Serves this node's identity on the tailnet, and in userspace mode forwards the tailnet's Ergo port to the local acceptor. If Tailscale goes away, it fails and the supervisor restarts it. |
| `tailscale_router` | always | Finds the Ergo nodes on the tailnet, adds and removes their routes and forwarders, and adds `Routes`. Publishes `PeerSet` to the `tailscale_peers` event (buffered, so new subscribers get the current value). |
| `tailscale_radar` | `Options.Radar` is set | Reports to the radar application (see Health and metrics). |

They run under `tailscale_sup` (one-for-one, transient restarts). The application is permanent: if Tailscale can't be kept up, the node stops. Failing to log in is not counted as that: the node actor keeps retrying, and stays down meanwhile.

## Options

| Option | Default | Description |
|---|---|---|
| AuthKey | `TS_AUTHKEY` | Pre-auth key. Only needed until the node has state. Without either, a login URL is logged |
| ControlURL | Tailscale's | Control server, e.g. Headscale |
| Hostname | the node name, with characters outside `[a-z0-9-]` replaced | Name on the tailnet (`worker1@host1` becomes `worker1-host1`) |
| AdvertiseTags | none | ACL tags to ask for (`tag:ergo`) |
| Ephemeral | false | The control server removes the node soon after it goes offline |
| Dir / Store | `ergo-tailscale/<Hostname>` in the user config dir / a file in Dir | Node state: keys and login. A `mem.Store` needs `Ephemeral` |
| ListenPort | automatic | WireGuard UDP port |
| AcceptRoutes | false | Use the subnet routes other nodes advertise; with `Tun`, also route them to the tun device |
| AdvertiseRoutes | none | Subnet routes this node serves (see Subnet routes). Needs `Tun` |
| NoSNAT | false | Keep the source address of traffic forwarded to the advertised routes |
| Tun / TunName / MTU | false / `tailscale0` / 1280 | Run on a tun device (see Userspace or tun) |
| ErgoPort | the first acceptor's | The acceptor peers reach |
| IdentityPort | 11250 | Tailnet port nodes say who they are on. The same on every node |
| RoutePeers | false | Route Ergo to every node found |
| PeerTags | every peer | Only tailnet nodes with one of these tags are asked |
| Routes | none | Static Ergo routes over the tailnet |
| Logger | stderr, info | Tailscale's logs: notices and login URLs at info, the backend's own at debug |
| StartTimeout / RetryInterval | 1m / 3s | One attempt to come up, and the wait after a failed one |
| DiscoveryInterval | 10s | Re-read the peers, and longest wait before asking a peer again |
| Radar / RadarInterval | false / 5s | Report health and metrics to the radar application |

## Health and metrics

With `Radar: true`, the node reports to the [radar application](https://docs.ergo.services/extra-library/applications/radar). Radar must run on the node too, listed before tailscale:

```go
Applications: []gen.ApplicationBehavior{
    radar.CreateApp(radar.Options{Port: 9090}),
    tailscale.CreateApp(tailscale.Options{Radar: true, ...}),
}
```

- **Readiness:** the signal `tailscale_node` is down while Tailscale is, so `/health/ready` answers 503 until it is up.
- **Metrics** on `/metrics`, each with radar's `node` label:

| Metric | Type | What |
|---|---|---|
| `tailscale_up` | gauge | 1 while Tailscale is up |
| `tailscale_peers{relayed}` | gauge | Tailnet peers, direct and relayed through DERP |
| `tailscale_nodes` | gauge | Ergo nodes found on the tailnet |
| `tailscale_routed_nodes` | gauge | Ergo nodes routed over the tailnet |
| `tailscale_restarts_total` | counter | Times the data plane went away and was started again |
| `tailscale_start_failures_total` | counter | Failed attempts to bring Tailscale up |
| `tailscale_discovery_failures_total` | counter | Times a peer could not be asked which Ergo node it runs |

## Notes and limits

- **The auth key** is passed to tsnet and goes nowhere else: not in Inspect, not in errors, not in the identity.
- **Who may connect:** anyone the tailnet's ACLs let reach the Ergo port, and who passes the Ergo cookie check. Keep the cookie strong, and use `PeerTags` with ACLs on a shared tailnet.
- **Two nodes, one name:** if a peer says it runs a node that another peer already runs, the newest wins the route. A node that restarts with new state shows up as a new peer, so this is expected for a while.
- **Several applications in one process** each need their own `Dir` (the default is per hostname) or `Store`.
- **First contact** can wait for a timeout while Tailscale sets up the path. The first identity request often goes out before the path is ready, and the retry 1s later finds it.
- **Tun mode** gives tsnet a tun device, but tsnet's own listeners (the identity port) still take precedence on the tailnet addresses. Don't run another program on `IdentityPort`.
- **Status changes** come from the IPN bus: the node is down from the moment the backend leaves `Running` (logged out, key expired) until it is back.

## Examples

They run with Docker Compose, with a Headscale control server, so no Tailscale account is needed. They live in [`examples/`](examples), one Go module that uses this one.

- [`examples/ping`](examples/ping): two nodes on networks that can't reach each other, one in userspace and one on a tun device, find each other on the tailnet and call each other's `pong` process every few seconds. Each logs whether the path is direct or relayed.

  ```bash
  cd examples/ping && docker compose up --build
  ```

## License

MIT, see [LICENSE](../LICENSE).
