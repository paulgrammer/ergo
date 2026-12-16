# Overlay

Names for the hosts of a Nebula network. The controller runs Nebula (signer and lighthouse) and the DNS server, which answers with each member's Nebula address. The hosts use it as their resolver, so plain programs reach each other over Nebula by name. No registrar is needed.

| Service | What it is |
|---|---|
| `controller` | Nebula's signer and lighthouse, and the dns application, at `10.230.0.53` |
| `a`, `b` | Nebula hosts with an HTTP server on `:8080` |

```bash
docker compose up --build -d
docker compose exec a dig +short host.b.node.ergo.internal      # b's Nebula address
docker compose exec a curl -s host.b.node.ergo.internal:8080    # over Nebula: b sees a's Nebula address
docker compose exec a dig +short example.com                    # forwarded
docker compose down
```

It's a Go module of its own, because it uses the nebula module too. It builds from the repository root.
