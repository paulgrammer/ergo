# Pod network over Nebula

Two workers on networks that can't reach each other each run an nginx pod. The cni application gives each pod an address from its worker's own subnet, and Nebula routes every worker's subnet, so the pods reach each other by address, relayed by the hub.

| Service | What it is |
|---|---|
| `hub` | Nebula's signer, lighthouse and relay, on both networks, and the third voter of the raft group holding the subnet leases. It allows `10.244.0.0/16` in certificates |
| `w1`, `w2` | A worker each: containerd, runc and the CNI plugins, and an Ergo node with nebula, raft, cri and cni. Its nginx pod answers with the address the request came from |

Each worker gets a subnet from the raft group, writes `/etc/cni/net.d/05-ergo.conflist` for it, and renews its Nebula certificate with the subnet in it; the other worker routes the subnet through it. Every 5s each worker has its pod curl the other's:

```bash
docker compose up --build -d
docker compose logs -f w1 w2 | grep podnet
# podnet: pod 10.244.1.2 -> pod 10.244.0.2 on 'node@w2' (subnet 10.244.0.0/24): hello from web (10.244.0.2), you came from 10.244.1.2
docker compose exec w1 ip route     # 10.244.0.0/24 dev tun0: w2's subnet over Nebula
docker compose down -v
```

`you came from` is the calling pod's own address: nothing on the way rewrites it. Traffic from the pods to anywhere outside `10.244.0.0/16` leaves with the worker's address.

The containers are privileged: containerd runs containers, and Nebula a tun device.
