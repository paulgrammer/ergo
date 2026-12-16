# Ping

The smallest use of the nebula application. A hub and two members that can't reach each other on the underlay call each other over Nebula.

| Service | What it is |
|---|---|
| `hub` | The signer (certificates and addresses), the lighthouse and the relay, on both networks |
| `alice`, `bob` | Members on separate networks. They enroll with the hub, with no certificates to configure, then call each other's `pong` process every few seconds. The calls go over Nebula, relayed by the hub |

```bash
docker compose up --build
docker compose exec alice ip addr show tun0
docker compose down
```
