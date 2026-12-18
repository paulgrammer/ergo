# Pod network over Tailscale

Three workers on networks that can't reach each other each run an nginx pod. The cni application gives each pod an address from its worker's own subnet and advertises the subnet as a Tailscale subnet route; Headscale approves it, and the other workers accept it. The pods reach each other by address, relayed by Headscale's DERP server.

| Service | What it is |
|---|---|
| `headscale` | The control server, with its embedded DERP relay, on all three networks. Its policy (`policy.json`) approves routes in `10.244.0.0/16` for the user `cni`. On start it creates the user and a reusable pre-auth key |
| `w1`, `w2`, `w3` | A worker each: containerd, runc and the CNI plugins, and an Ergo node with tailscale (on a tun device), raft, cri and cni. Its nginx pod answers with the address the request came from |

```bash
docker compose up --build -d
docker compose logs -f w1 w2 w3 | grep podnet
# podnet: pod 10.244.2.2 -> pod 10.244.0.2 on 'node@w1' (subnet 10.244.0.0/24): hello from web (10.244.0.2), you came from 10.244.2.2
docker compose exec w1 ip route     # the other subnets: dev tailscale0
docker compose exec headscale headscale nodes list-routes
docker compose down -v
```

A worker's network is ready once Headscale has approved its route; until then cni reports `NetworkDown` with the reason. The raft group holding the leases is the three workers.

The containers are privileged: containerd runs containers, and Tailscale a tun device.
