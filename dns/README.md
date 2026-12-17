# dns Application

A DNS server inside an Ergo node, so programs that don't speak Ergo can find Ergo nodes and services: Prometheus, nginx, `curl`, `ssh`, a database client. It answers from what the cluster already knows:

- **The registrar**: which nodes exist and where, which applications run where, with their tags and weights.
- **An overlay network** (optional): the nodes' Nebula addresses, from the membership the [nebula](../nebula) signer publishes, or their tailnet addresses, from the nodes the [tailscale](../tailscale) application finds.
- **Health checks**: for services, only the instances that pass their check are served.

Names outside the zone can be forwarded upstream, so the server can be a machine's or a container's only resolver.

## Installation

```bash
go get github.com/paulgrammer/ergo/dns
```

## Starting

Load and start the dns application on a node with a registrar that knows the cluster, such as [etcd](https://github.com/ergo-services/registrar):

```go
import (
    "ergo.services/ergo"
    "ergo.services/ergo/gen"
    "ergo.services/registrar/etcd"
    "github.com/paulgrammer/ergo/dns"
)

func main() {
    registrar, _ := etcd.Create(etcd.Options{Endpoints: []string{"etcd:2379"}})
    options := gen.NodeOptions{
        Applications: []gen.ApplicationBehavior{
            dns.CreateApp(dns.Options{
                Listen: "0.0.0.0:53",
                Services: map[string]dns.Service{
                    "web":     {Application: "web", Port: 8080, Check: "http://{addr}:9090/health/ready"},
                    "metrics": {Application: "radar", Port: 9090, Check: "http://{addr}:9090/health/live"},
                },
                Forward: []string{"10.0.0.2:53"}, // everything else
            }),
        },
    }
    options.Network.Registrar = registrar
    node, err := ergo.StartNode("dns@ns1", options)
    if err != nil {
        panic(err)
    }
    node.Wait()
}
```

## Names

The zone is `ergo.internal.` by default (`Options.Zone`).

| Name | Records | Answer |
|---|---|---|
| `<name>.<host>.node.ergo.internal` | A, AAAA | The node `<name>@<host>`: `exec.host-a.node.ergo.internal` is `exec@host-a`. Its overlay address if it has one, otherwise the hosts of its registrar routes |
| `<app>.app.ergo.internal` | A, AAAA | The nodes where the application runs and is in rotation |
| `<tag>.<app>.app.ergo.internal` | A, AAAA | The same, only instances with the tag: `canary.web.app.ergo.internal` |
| `<service>.svc.ergo.internal` | A, AAAA | A service's healthy instances |
| `_<service>._tcp.ergo.internal` | SRV | The same, with the service's port. Targets are node names, and their addresses come in the additional section |
| `ergo.internal` | SOA, NS | The zone |

- **Rotation.** An application instance is left out when it isn't running, or when its weight is negative. `process.Application().SetWeight(-1)` drains a node from every name, and `SetWeight(0)` puts it back.
- **Order.** Answers for applications and services are shuffled, so clients that take the first address spread over all of them.
- **Case.** DNS names are case-insensitive, so node names are looked up in lower case. Use lower-case node names.
- **Errors.** A name the zone doesn't have is NXDOMAIN. A name that exists without the type asked for is an empty NOERROR. A registrar that can't answer gives SERVFAIL. That includes Ergo's built-in registrar for application names, since only registrars such as etcd know where applications run.
- **TTL.** Answers live `TTL` (5s by default), so clients follow changes quickly.

## Services and health

A `Service` is a name for the nodes running an application, optionally narrowed by `Tags`. The zone actor looks up the instances every `RefreshInterval` (5s) and checks them all at once:

- `Check: "http://{addr}:9090/health/ready"`: an instance must answer 2xx. Radar's `/health/ready` and `/health/live` fit well, since they're how Ergo nodes report their health. `https://` works too.
- `Check: "tcp://{addr}:5432"`: an instance must accept a connection.
- `Probe: func(ctx, node, addr) error`: a check in Go.
- No check: every instance that runs the application.

In a check, `{addr}` is the instance's address, `{port}` the service's `Port` and `{node}` the node name. An instance is served once it passes, and dropped when it fails or leaves. The node logs both:

```
dns: web: serving 'worker@w2'
dns: web: no longer serving 'worker@w2': http://172.30.0.4:9090/health/ready: 503 Service Unavailable
```

If no instance passes, the name answers empty rather than NXDOMAIN: the service exists, but nothing serves it now.

## Overlay addresses

With Nebula, use the hosts' overlay addresses. Programs then reach each other through Nebula by name, encrypted, across networks that can't route to each other:

```go
dns.CreateApp(dns.Options{
    Overlay: &dns.Overlay{
        Event: nebula.MembershipOn("controller@controller"), // the signer's membership event
        Addrs: nebula.MemberAddrs,                           // the members' addresses from it
    },
})
```

The node subscribes to the event and keeps the last addresses if the publisher goes away, until it's back. A node on the overlay is answered with its overlay address, and other nodes from the registrar. With an overlay, the node names work even without a registrar that knows the cluster.

`Overlay` takes any event, and a function that reads `map[node][]netip.Addr` from its messages, so it isn't tied to Nebula. With [Tailscale](../tailscale), use the nodes' tailnet addresses:

```go
dns.CreateApp(dns.Options{
    Overlay: &dns.Overlay{Event: tailscale.PeersOn("worker1@host1"), Addrs: tailscale.PeerAddrs},
})
```

## Forwarding

`Forward` lists upstream servers for names outside the zone. They're tried in order, over the protocol the question came in. Without `Forward`, those questions are refused. In Docker, `127.0.0.11:53` is the container's own resolver.

## Pointing programs at it

- **Containers.** Give the dns node a fixed address and set `dns: [that address]` on the containers. Docker's resolver then sends it every name Docker doesn't know.
- **Hosts.** Use systemd-resolved with `DNS=<address>` and `Domains=~ergo.internal`, so only the zone goes to it. Or use it as the only resolver, with `Forward`.
- **Prometheus.** `dns_sd_configs` with `type: SRV` and `names: [_metrics._tcp.ergo.internal]`.
- **nginx.** A `resolver` with `valid=5s`, and `proxy_pass` to a variable holding `web.svc.ergo.internal`, so nginx resolves it again.

## Who can ask

DNS has no access control, so anything that reaches the server can list your nodes and services by name. Listen on a private or overlay address (`Listen`), not a public one. Port 53 needs root or `CAP_NET_BIND_SERVICE`. The default, `127.0.0.1:5353`, needs neither.

## Health and metrics

With `Radar: true`, dns reports to [radar](https://docs.ergo.services/extra-library/applications/radar). radar must run on the same node and be listed before dns:

```go
Applications: []gen.ApplicationBehavior{
    radar.CreateApp(radar.Options{Port: 9090}),
    dns.CreateApp(dns.Options{Radar: true, ...}),
},
```

**Readiness.** The `dns` signal is on radar's `/health/ready`. It is up once the server listens. With an `Overlay`, it stays down until the first addresses arrive, so nothing is sent a node's registrar address when its overlay address is expected.

**Metrics** on `/metrics`, with a `node` label, reported every `RadarInterval`:

| Metric | Type | Labels |
|---|---|---|
| `dns_queries_total` | counter | `kind`: `node`, `app`, `svc`, `srv`, `apex`, `invalid` (a name outside the scheme), `forward` (outside the zone). `rcode`: `noerror`, `nxdomain`, `servfail`, `refused`... |
| `dns_service_instances` | gauge | `service`, `state`: `serving`, or `failing` its check |
| `dns_overlay_nodes` | gauge | Nodes with an overlay address, with an `Overlay` |

## Processes

| Process | Kind | What it does |
|---|---|---|
| `dns_sup` | supervisor, one-for-one | Restarts the zone |
| `dns_zone` | actor | Runs the server, follows the overlay event, checks services. Ergo's Observer shows its zone, address and the instances it serves |

## Options

| Option | Default | Meaning |
|---|---|---|
| `Zone` | `ergo.internal.` | The domain it answers for |
| `Listen` | `127.0.0.1:5353` | UDP and TCP address |
| `TTL` | 5s | Lifetime of the answers |
| `Services` | | Names for application instances: `Application`, `Tags`, `Port`, `Check` or `Probe` |
| `Overlay` | | `Event` and `Addrs`: overlay addresses, used before the registrar's |
| `Forward` | | Upstream servers for other names; none: refused |
| `RefreshInterval` | 5s | How often services are looked up and checked |
| `CheckTimeout` | 2s | Limit for one check |
| `Radar` | false | Report readiness and metrics to the radar application |
| `RadarInterval` | 2s | How often metrics are reported |

## Tests

```bash
go test ./...   # a fake registrar, real DNS over UDP and TCP, HTTP checks, an overlay event, forwarding
```

## Examples

They live in [`examples/`](examples).

- [`examples/discovery`](examples/discovery): etcd, three workers, the dns node, Prometheus and a client, in Docker Compose. The workers run radar and a `web` application; `w3` is tagged `canary`. Prometheus finds every node's metrics through `_metrics._tcp`, with no target list. A worker's `/down` makes radar report it not ready, so it leaves `web.svc`. Its `/drain` sets its weight to -1, so it leaves every name until `/undrain`.

  ```bash
  cd examples/discovery && docker compose up --build -d
  docker compose exec client dig +short web.svc.ergo.internal
  docker compose exec client dig +short canary.web.app.ergo.internal
  docker compose exec client dig SRV _metrics._tcp.ergo.internal
  docker compose exec client sh -c 'for i in 1 2 3 4 5 6; do curl -s web.svc.ergo.internal:8080; done'
  docker compose exec client curl -s w2:8080/down       # gone from web.svc within ~5s
  docker compose exec client curl -s w3:8080/drain      # gone from web.app and canary.web.app
  open http://localhost:19090/targets                    # Prometheus' targets, found by SRV
  docker compose down
  ```

- [`examples/overlay`](examples/overlay): a Nebula network whose hosts reach each other by name. The controller runs Nebula's signer and lighthouse and the DNS server, which answers with the members' overlay addresses. No registrar is needed. The hosts use it as their resolver. It's a module of its own, since it needs the nebula module too.

  ```bash
  cd examples/overlay && docker compose up --build -d
  docker compose exec a dig +short host.b.node.ergo.internal     # b's Nebula address
  docker compose exec a curl -s host.b.node.ergo.internal:8080   # over Nebula
  docker compose down
  ```

## License

MIT, see [LICENSE](../LICENSE).
