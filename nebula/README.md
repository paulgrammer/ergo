# Nebula Application

Ergo nodes talk over direct TCP connections. Ergo has no mesh networking and no multi-hop routing; its proxy routes are not implemented yet. So two nodes on different networks, behind NAT, or in different clouds cannot reach each other. Media and other non-Ergo traffic between them has the same problem.

This application embeds [Nebula](https://github.com/slackhq/nebula) **in the node process** and plugs it into Ergo. You don't need a nebula binary, a config file or a sidecar:

- **Enrollment over Ergo.** A *signer* node issues certificates and Nebula addresses, so nodes start with no PKI at all. Each node generates its private key itself and only sends the public key, so the key never leaves the node. A node can only enroll under its own Ergo node name, which the signer checks against the authenticated connection.
- **Renewal in place.** Certificates are renewed before they expire and applied without dropping tunnels.
- **Membership.** The signer publishes the trust bundle, the lighthouses and the members as an event. Members apply changes as they arrive.
- **Ergo over Nebula.** With `RouteMembers`, every member gets a static route to every other member's Nebula address, so Ergo connections between members run inside Nebula.
- **State as an event.** Actors can `Monitor` or `Link` to Nebula and get `MessageUp` and `MessageDown`.

## Installation

```bash
go get github.com/paulgrammer/ergo/nebula
```

## Starting

With enrollment, a cluster has one **hub** that every node can reach over the underlay (the real network), and any number of **members** that need no certificates at all.

Load and start the Nebula application on your **hub** node. It runs the signer, and is also the lighthouse and relay:

```go
import (
    "net/netip"

    "ergo.services/ergo"
    "ergo.services/ergo/gen"
    "github.com/paulgrammer/ergo/nebula"
)

func main() {
    store, _ := nebula.NewFileStore("/var/lib/nebula") // keeps the CA and the address leases

    options := gen.NodeOptions{
        Applications: []gen.ApplicationBehavior{
            nebula.CreateApp(nebula.Options{
                AmLighthouse: true,
                AmRelay:      true,
                TunDisabled:  true, // a lighthouse and relay needs no tun device, so no privileges
                Authority: &nebula.AuthorityOptions{
                    Network: netip.MustParsePrefix("100.64.0.0/24"),
                    Store:   store,
                    Lighthouses: []nebula.Lighthouse{{
                        Node: "hub@hub", Addr: "100.64.0.1", Underlay: []string{"hub.example.com:4242"},
                    }},
                },
                // The hub enrolls with itself.
                Enrollment: &nebula.Enrollment{Signers: []gen.Atom{"hub@hub"}},
            }),
        },
    }
    options.Network.Acceptors = []gen.AcceptorOptions{{Host: "0.0.0.0", Port: gen.DefaultPort}}

    node, _ := ergo.StartNode("hub@hub", options)
    node.Wait()
}
```

Load and start the Nebula application on every **member** node, a worker for example. No certificates are configured: the member generates its key, enrolls with the hub and brings Nebula up:

```go
func main() {
    options := gen.NodeOptions{
        Applications: []gen.ApplicationBehavior{
            nebula.CreateApp(nebula.Options{
                Enrollment: &nebula.Enrollment{
                    Signers:      []gen.Atom{"hub@hub"},
                    Groups:       []string{"worker"}, // shown in the membership; usable in firewall rules
                    RouteMembers: true,               // Ergo to the other members goes over Nebula
                },
            }),
            // your applications
        },
    }
    // Every interface: other members reach this node on its Nebula address.
    options.Network.Acceptors = []gen.AcceptorOptions{{Host: "0.0.0.0", Port: gen.DefaultPort}}

    node, _ := ergo.StartNode("worker1@host1", options)

    // Enrollment goes over the underlay, before Nebula is up.
    hub := gen.NetworkRoute{Route: gen.Route{Host: "hub.example.com", Port: gen.DefaultPort}}
    node.Network().AddRoute("^hub@hub$", hub, 10)

    node.Wait()
}
```

From then on, an Ergo call from one member to another - `process.Call(gen.ProcessID{Name: "pong", Node: "worker2@host2"}, ...)` - travels inside Nebula, relayed by the hub when the members can't reach each other directly. A member runs Nebula with a tun device, so it needs `CAP_NET_ADMIN` (in a container: `cap_add: [NET_ADMIN]` and `/dev/net/tun`).

Members must reach the signer **over the underlay**, through a static route as above or a registrar, because Nebula isn't up until they have enrolled. Signers are never routed over Nebula, so renewing a certificate never depends on the tunnels that certificate keeps alive.

### With configured certificates

```go
nebula.CreateApp(nebula.Options{
    CAFile: "ca.crt", CertFile: "host.crt", KeyFile: "host.key",
    Lighthouses: []nebula.Lighthouse{{Addr: "100.64.0.1", Underlay: []string{"hub.example.com:4242"}}},
    Routes:      []nebula.Route{{Match: "packager@.*", Host: "100.64.0.3"}},
})
```

`nebula.NewCA` and `nebula.SignHost` create these files. `nebula.Reload` re-reads them after you rotate them.

## Using from actors

```go
func (a *MyActor) Init(args ...any) error {
    info, err := nebula.Monitor(a) // current state + MessageUp/MessageDown from now on
    ...
}

func (a *MyActor) HandleEvent(ev gen.MessageEvent) error {
    switch m := ev.Message.(type) {
    case nebula.MessageUp:
        // m.Info.Addrs: this node's Nebula addresses
    case nebula.MessageDown:
    }
    return nil
}
```

```go
nebula.GetInfo(process)          // this node's Info (name, addresses, groups, unsafe networks, state)
nebula.Lookup(process, node)     // another node's Info, over Ergo
nebula.Peers(process)            // current tunnels: direct (underlay address) or relayed
nebula.Reload(process)           // re-read configured PKI files
nebula.SetUnsafeNetworks(process, networks) // renew as a gateway to other networks (see Unsafe routes)
nebula.Monitor(process) / Link   // subscribe to the state event
nebula.MembershipOn(signer)      // the signer's membership event, for MonitorEvent
nebula.MemberAddrs(message)      // members' Nebula addresses from a Membership
```

The last two give the [dns application](../dns) the hosts' overlay addresses, so programs reach each other over Nebula by name:

```go
dns.CreateApp(dns.Options{
    Overlay: &dns.Overlay{Event: nebula.MembershipOn("controller@controller"), Addrs: nebula.MemberAddrs},
})
```

## Processes

| Process | Runs when | What it does |
|---|---|---|
| `nebula_signer` | `Options.Authority` is set | Serves `EnrollRequest` over Ergo. Rejects a node enrolling under another node's name. Allocates and leases addresses, and signs the node's public key. Publishes `Membership` to the `nebula_membership` event (buffered, so new subscribers get the current value). With several signers, only the leader does this; the others refuse enrollments and relay the leader's membership. |
| `nebula_election` | `Authority.Signers` lists more than one signer | Elects the leading signer with [`ergo.services/actor/leader`](https://docs.ergo.services/extra-library/actors/leader) and tells `nebula_signer` its role. |
| `nebula_tunnel` | always | Runs embedded Nebula with its config built in memory. Applies credentials and membership in place. Installs and removes Ergo routes. Publishes `MessageUp`/`MessageDown` to the `nebula` event. If Nebula exits, the supervisor restarts it. |
| `nebula_enroller` | `Options.Enrollment` is set | Enrolls with the first signer that answers, retrying on failure. Renews ahead of expiry (`RenewBefore`, default a third of the certificate lifetime). Go timers stop while the host is suspended, so a wall-clock check also runs every `RenewCheckInterval` (10m) and renews at once if the renewal point has passed. Set `RenewCheckSpec` to run that check as a node cron job named `nebula_renew_check` instead. The job is removed when the application stops. Monitors the signer's membership event; if that signer goes away, watches it or another signer again. |
| `nebula_radar` | `Options.Radar` is set | Reports to the radar application (see Health and metrics). |

They run under `nebula_sup` (one-for-one, transient restarts). The application is permanent: if Nebula can't be kept up, the node stops.

## Options

| Option | Default | Description |
|---|---|---|
| CA/Cert/Key (or *File) | none | Configured PKI. Inline PEM wins over files. Use either this or Enrollment. |
| Enrollment | none | Get the certificate from a signer: `Signers`, `Groups`, `ErgoPort`, `RouteMembers`, `UnsafeNetworks`, `RouteUnsafe`, `RetryInterval` (3s), `RenewBefore` (a third of the lifetime), `RenewCheckInterval` (10m), `RenewCheckSpec` (cron spec, replaces the interval check) |
| Authority | none | Make this node a signer (see below) |
| Routes | none | Static Ergo routes over Nebula |
| Lighthouses | from signer | Lighthouses a member pins |
| AmLighthouse / AmRelay | false | Lighthouse and relay roles |
| AdvertiseAddrs | none | Extra underlay addresses to announce (port forwarding) |
| ListenHost / ListenPort | 0.0.0.0 / random (4242 for a lighthouse) | UDP socket |
| Relays / DisableRelays | the lighthouses / false | Fallback when hole punching fails |
| TunDisabled / TunDevice / MTU | false / Nebula's / 1300 | A tun device needs `CAP_NET_ADMIN` (and `/dev/net/tun` in a container) |
| Firewall | `AllowAll()` | Nebula firewall rules (`Group`, `Groups`, `Host`, `CIDR`, `LocalCIDR`) |
| UnsafeRoutes | none | Static routes to non-Nebula networks through gateways (see Unsafe routes) |
| Gateway | none | Forward into the unsafe networks in this node's certificate: IPv4 forwarding and, with `Masquerade`, an nftables rule. Linux. |
| Logger | stderr, warnings | Nebula's own logs |
| Radar / RadarInterval | false / 5s | Report health and metrics to the radar application (see Health and metrics) |

| AuthorityOptions | Default | Description |
|---|---|---|
| Network | required | Network addresses are issued from |
| Store | in memory (one signer) | CA and address leases. Use `NewFileStore(dir)` so a restarted signer keeps them. Several signers must share one, and it's required then. |
| Signers / MinSigners | none / a majority | Several signers, this one included, that elect a leader (see Several signers) |
| CertTTL / CATTL | 30 days / 10 years | Certificate lifetimes |
| Lighthouses / Reserved | none | Lighthouses with a `Node` get their `Addr` reserved |
| Authorize | accept, with the requested groups | Decide who may enroll and with which groups |
| Rotation | off | Opt-in automatic CA rotation (see below) |
| UnsafeNetworks | none | Networks members may be gateways to (see Unsafe routes) |

### Several signers

One signer is a single point of failure for enrollment and renewal, though not for the network: members keep their tunnels while it's down. To keep issuing through a failure, run several signers that share a `Store` and list each other in `Signers`:

```go
signers := []gen.Atom{"signer@a", "signer@b", "signer@c"}

// On each of the three:
nebula.Options{
    Authority: &nebula.AuthorityOptions{
        Network: netip.MustParsePrefix("100.64.0.0/24"),
        Store:   sharedStore, // one they all reach, e.g. backed by a database
        Signers: signers,
    },
    Enrollment: &nebula.Enrollment{Signers: signers},
}

// Members list them all too, and try them in order.
nebula.Options{Enrollment: &nebula.Enrollment{Signers: signers}}
```

The signers elect a leader with [`ergo.services/actor/leader`](https://docs.ergo.services/extra-library/actors/leader). Only the leader issues certificates, rotates the CA and publishes the membership, so addresses are never allocated twice. The others refuse enrollments with the leader's name, and members move on to the next signer. They also relay the leader's membership, so a member keeps getting updates whichever signer it watches. A signer that becomes leader loads the CA and the leases from the store first.

- `MinSigners` is how many signers must see each other for one to lead. The default, a majority, means two groups split apart can't both have a leader, but a majority must be up to issue. With two signers, that's both.
- The signers reach each other over the underlay, like members reach them: a registrar or static routes.
- `NewMemoryStore` and `NewFileStore` are for a single signer, unless the file store's directory is shared and only the leader writes to it.

### CA rotation

Set `Rotation` and the signer rotates its CA before it expires, following Nebula's [rotation guide](https://nebula.defined.net/docs/guides/rotating-certificate-authority/), without dropping a tunnel:

```go
Authority: &nebula.AuthorityOptions{
    Network:  netip.MustParsePrefix("10.42.0.0/16"),
    Store:    store,
    Rotation: &nebula.CARotation{}, // the defaults below
},
```

| CARotation | Default | Description |
|---|---|---|
| Before | 90 days | Start a rotation this long before the signing CA expires. Must be more than `Stage + CertTTL` and less than `CATTL`. |
| Stage | 24 hours | How long the new CA is only trusted before it signs, so every member has it in its trust bundle first |
| CheckInterval | 1 hour | How often the signer checks for the next step |

The steps:

1. **Stage:** a new CA is created and added to the trust bundle. Members pick it up from the membership event and reload. The old CA still signs.
2. **Promote:** after `Stage`, the new CA signs. Members whose certificate came from the old CA renew right away.
3. **Retire:** once no lease from the old CA is still valid, and `Stage` has passed since the promotion so every tunnel has re-handshaked with the new certificates, the old CA leaves the trust bundle.

Each step is saved in the store, so a restarted signer carries on where it was. Inspect the signer for `ca_signing`, `ca_trusted`, `ca_staged_signs_at` and `certs_from_old_ca`.

### Unsafe routes

A member can be a gateway to a network whose devices don't run Nebula (an office LAN, a VPC), as in Nebula's [unsafe routes guide](https://nebula.defined.net/docs/guides/unsafe_routes/). Every step of that guide is done by the application, with nothing to run or edit on the hosts:

```go
// The signer: which networks members may be gateways to.
Authority: &nebula.AuthorityOptions{
    Network:        netip.MustParsePrefix("10.42.0.0/16"),
    UnsafeNetworks: []netip.Prefix{netip.MustParsePrefix("192.168.100.0/24")},
},

// The gateway: the network goes in its certificate, and it forwards the traffic.
nebula.Options{
    Enrollment: &nebula.Enrollment{
        Signers:        []gen.Atom{"hub@hub.example.com"},
        UnsafeNetworks: []netip.Prefix{netip.MustParsePrefix("192.168.100.0/24")},
    },
    Gateway: &nebula.Gateway{Masquerade: true},
}

// Everyone else: route the gateways' networks through them.
Enrollment: &nebula.Enrollment{Signers: signers, RouteUnsafe: true},
```

| Step in the guide | Done by |
|---|---|
| Sign the network into the gateway's certificate | The signer, for networks within `AuthorityOptions.UnsafeNetworks` (a request for anything else is refused; `Authorize` sees the request too) |
| Add `tun.unsafe_routes` on the other hosts | `RouteUnsafe`: from the membership, updated in place as gateways come and go. Several gateways to one network are balanced. |
| Firewall rules with `local_cidr` on the gateway | `AllowAll()` already covers it, both ways. With your own rules, set `LocalCIDR` to the network (or `FirewallAny`) on the inbound rules that should reach it, and on the outbound rules for traffic from it (a gateway whose network starts connections, as pods do). |
| `net.ipv4.ip_forward=1` on the gateway | `Gateway`. Where `/proc/sys` is read-only (containers), set the sysctl on the container instead. |
| Masquerade, or a route back on the LAN | `Gateway.Masquerade`: an nftables rule over netlink (no `iptables` binary), in its own table, removed when Nebula stops |

To change a gateway's networks while it runs, call `nebula.SetUnsafeNetworks(process, networks)` on it: it renews its certificate with them at once (the signer must allow them), applies it in place, and the membership carries the change to the members with `RouteUnsafe`. `Info.Unsafe` shows the networks the current certificate carries. With the default firewall (`AllowAll()`), traffic between members' unsafe networks passes on both sides once the certificates carry them; existing tunnels pick a new certificate up on their next re-handshake. The [cni application](../cni) uses this to route each node's pod subnet.

The gateway needs `CAP_NET_ADMIN`. Configured-PKI nodes can use `Options.UnsafeRoutes` for static routes, with certificates signed with unsafe networks elsewhere.

## Health and metrics

With `Radar: true`, the node reports to the [radar application](https://docs.ergo.services/extra-library/applications/radar), which must run on the node too, listed before nebula:

```go
Applications: []gen.ApplicationBehavior{
    radar.CreateApp(radar.Options{Port: 9090}),
    nebula.CreateApp(nebula.Options{Radar: true, ...}),
}
```

- **Readiness:** the signal `nebula_tunnel` is down while the data plane is, so `/health/ready` answers 503 until Nebula is up.
- **Metrics** on `/metrics`, each with radar's `node` label:

| Metric | Type | What |
|---|---|---|
| `nebula_up` | gauge | 1 while the data plane is up |
| `nebula_peers{relayed}` | gauge | Tunnels to other hosts, direct and relayed |
| `nebula_restarts_total` | counter | Data plane exits the supervisor restarted |
| `nebula_address_changes_total` | counter | Data plane replaced for a new address |
| `nebula_cert_not_after_seconds` | gauge | When this node's certificate expires (Unix time), with Enrollment |
| `nebula_renewals_total` / `nebula_renewal_failures_total` | counter | Renewals, and failed enrollments and renewals |
| `nebula_signer_members` | gauge | Members the signer knows, with Authority |
| `nebula_signer_issued_total` / `nebula_signer_rejected_total` | counter | Certificates issued, enrollments refused |
| `nebula_signer_ca_not_after_seconds` | gauge | When the signing CA expires (Unix time) |
| `nebula_signer_cas_trusted` / `nebula_signer_certs_from_old_ca` | gauge | 2 trusted CAs and the old CA's live certificates during a rotation |

The reporter reads the actors every `RadarInterval` (5s) with what they report to `Inspect`, so an alert on `time() > nebula_cert_not_after_seconds - 86400` catches a node that stopped renewing.

## Notes and limits

- **Who may enroll:** anyone who passes the Ergo cookie check. Use TLS and a strong cookie on the signer's acceptor, and use `Authorize` to restrict names and groups.
- **Changed address:** a renewal normally reloads Nebula in place. If the signer hands out a different address - a signer that lost its leases, for example after a restart with the memory store - Nebula can't take it in place, so the data plane is restarted on the new address. Members see `MessageDown` then `MessageUp`. Give the signer a `NewFileStore` (or a shared store) to keep addresses stable.
- **CA rotation** needs a persistent `Store`: with the memory store a restarted signer starts a new CA, and every member has to enroll again.
- **Nebula v1.11** has a race between `Close` and `Read` in its disabled tun device. Stopping right after starting can leave a reader blocked, so a stop gives up waiting after 5s. Tests that run real Nebula instances are skipped under `-race`; the actor tests run on a fake data plane and do run under `-race`.

## Examples

They run with Docker Compose, on networks that can't reach each other, and start without any certificates. They live in [`examples/`](examples), one Go module that uses this one.

- [`examples/ping`](examples/ping): the smallest setup. A hub and two members, `alice` and `bob`, each calling the other's `pong` process over Nebula every few seconds, and logging whether the path is direct or relayed.

  ```bash
  cd examples/ping && docker compose up --build
  ```

- [`examples/managed`](examples/managed): a managed Nebula network, nothing else. A controller runs the network - enrollment, renewal, CA rotation, lighthouse and relay - with a status API, and hosts just join and get a Nebula interface any program can use. A gateway host routes a site network without Nebula to everyone else (unsafe routes). Set to rotate the CA every few minutes so you can watch it.

  ```bash
  cd examples/managed && docker compose up --build
  ```

- [`examples/videoplatform`](examples/videoplatform): a live and VOD encoding and packaging platform. An api node schedules jobs on transcoders (ffmpeg) and packagers (Shaka Packager); the stream, the files and the Ergo calls between them all go over Nebula. Outputs are HLS and DASH, with a web player.

  ```bash
  cd examples/videoplatform && docker compose up --build
  ```


## License

MIT, see [LICENSE](../LICENSE).
