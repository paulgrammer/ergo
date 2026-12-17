# Ping

The smallest use of the tailscale application. Two nodes that can't reach each other on the underlay join a tailnet run by Headscale, find each other, and call each other over it.

| Service | What it is |
|---|---|
| `headscale` | The control server, with its embedded DERP relay, on both networks. On start it creates a user and a reusable pre-auth key for the nodes |
| `alice` | A node running Tailscale in userspace: no tun device, and its Ergo connections go through forwarders on 127.0.0.1 |
| `bob` | A node running Tailscale on a tun device (`-tun`): its tailnet address is on `tailscale0`, and Ergo reaches peers on their tailnet addresses directly |

Neither node configures a route or an address. Each finds the other on the tailnet, which says which Ergo node it runs, and with `RoutePeers` their `pong` calls go over Tailscale, relayed by Headscale.

```bash
docker compose up --build
docker compose exec bob ip addr show tailscale0
docker compose down -v
```
