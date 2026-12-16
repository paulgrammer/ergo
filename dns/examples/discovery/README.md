# Discovery

Programs that don't speak Ergo find Ergo nodes through DNS. Prometheus scrapes every node's metrics without a target list, and a client reaches the `web` workers by name.

| Service | What it is |
|---|---|
| `etcd` | The registrar: which nodes and applications run where |
| `dns` | An Ergo node with the dns application, at `172.30.0.53`. It serves `web` (workers whose radar says ready) and `metrics` (every node's radar, its own too), and forwards other names to Docker |
| `w1`, `w2`, `w3` | Workers: radar, and a `web` application with an HTTP server on `:8080`. `w3` is tagged `canary` |
| `prometheus` | Finds its targets through `_metrics._tcp.ergo.internal`, on http://localhost:19090/targets |
| `client` | `dig` and `curl`, using the dns node as its resolver |

```bash
docker compose up --build -d
docker compose exec client dig +short web.svc.ergo.internal          # the ready workers
docker compose exec client dig +short canary.web.app.ergo.internal   # w3
docker compose exec client dig SRV _metrics._tcp.ergo.internal
docker compose exec client sh -c 'for i in 1 2 3 4 5 6; do curl -s web.svc.ergo.internal:8080; done'
docker compose exec client sh -c 'curl -s dns:9090/metrics | grep ^dns_'   # questions, instances
```

Take workers out and put them back. The dns node logs each change:

```bash
docker compose exec client curl -s w2:8080/down      # not ready: out of web.svc
docker compose exec client curl -s w3:8080/drain     # weight -1: out of web.app and canary
docker compose exec client curl -s w2:8080/up
docker compose exec client curl -s w3:8080/undrain
docker compose logs -f dns
docker compose down
```
