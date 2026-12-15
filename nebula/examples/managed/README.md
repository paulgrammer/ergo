# Managed Nebula

A self-hosted managed Nebula network: one controller runs it, hosts just join. There's no application code. The hosts get a Nebula interface (`tun0`), and any program can use it.

| Role | What it does |
|---|---|
| `controller` | Certificate authority (enrollment, renewal, automatic CA rotation), lighthouse and relay. Its CAs and address leases are kept on a volume. Serves a read-only status API. |
| `host` | Enrolls with the controller, with no certificates to configure, and keeps its Nebula interface up, renewing as it goes. With `-unsafe` it is also a gateway to a network without Nebula. |
| `device` | Not a Nebula node: a plain HTTP server standing in for a printer or a NAS. |

The compose file runs:

- a controller;
- two hosts, `laptop` (office network) and `server` (cloud network), which can't reach each other;
- a `gateway` host on the cloud and site networks;
- `nas`, a device without Nebula on the site network, which only the gateway can reach.

```bash
docker compose up --build
```

## Using the network

The hosts reach each other by their Nebula addresses:

```bash
docker compose exec laptop ping 100.64.0.3
docker compose exec server ip addr show tun0
```

## Reaching a network without Nebula

The gateway routes for the site network, 192.168.100.0/24 (Nebula's [unsafe routes](https://nebula.defined.net/docs/guides/unsafe_routes/)). The controller signs that network into the gateway's certificate (`-unsafe-allow` lists what it will sign). Every host then routes it through the gateway, and the gateway forwards and masquerades the traffic. The program does all of that: there's no `sysctl`, `iptables` or route to add by hand. Only the compose file turns on `net.ipv4.ip_forward`, because a container can't change it from inside.

```bash
docker compose exec laptop curl http://192.168.100.10/
# hello from nas, a device without Nebula; you reached it from 192.168.100.2:59812
docker compose exec laptop ip route | grep 192.168.100
# 192.168.100.0/24 dev tun0 scope link mtu 1300
```

The nas sees the gateway's address (`192.168.100.2`), because of the masquerade, so it needs no route back to Nebula. Without Nebula's route, the laptop can't reach the site network at all. The `unreachable` route the compose file adds is all that's left:

```bash
docker compose exec laptop sh -c 'ip route del 192.168.100.0/24 dev tun0; curl -m 3 http://192.168.100.10/'
docker compose restart laptop   # to get the route back
```

## Status

```bash
curl localhost:8095/status        # STATUS_PORT=9000 docker compose up, to publish another port
```

```json
{
  "network": "100.64.0.0/24",
  "rotation": { "before": "6m0s", "stage": "1m0s" },
  "cas": [
    { "name": "managed nebula", "fingerprint": "e3a1...", "role": "signing", "not_after": "..." },
    { "name": "managed nebula", "fingerprint": "16957f...", "role": "retiring", "not_after": "..." }
  ],
  "hosts": [
    { "node": "host@laptop", "addr": "100.64.0.2/24", "groups": ["host", "dev"], "online": true, "remote": "10.220.0.3:54611" },
    { "node": "host@gateway", "addr": "100.64.0.4/24", "groups": ["host", "gateway"], "unsafe_networks": ["192.168.100.0/24"], "online": true, "remote": "10.221.0.4:41022" },
    { "node": "host@server", "addr": "100.64.0.3/24", "groups": ["host", "prod"], "online": true, "remote": "10.221.0.3:42702" }
  ]
}
```

A CA's `role` is `signing`, `staged` (trusted but not signing yet) or `retiring` (trusted until no certificate from it is left). A host is `online` when it has a tunnel to the controller.

## Watching a rotation

The demo shortens every lifetime: the CA lasts 10 minutes, certificates 2, and a rotation starts 6 minutes before the CA expires. One full rotation takes about 6 minutes:

| Time | Step |
|---|---|
| 0:00 | The controller creates the first CA. The hosts enroll and renew every ~80s. |
| 4:00 | **Stage:** a new CA joins the trust bundle. The hosts reload, and nothing changes for traffic. |
| 5:00 | **Promote:** the new CA signs. The hosts see it in the membership and renew right away. |
| 6:00 | **Retire:** every host now has a certificate from the new CA, and tunnels have had a minute to re-handshake, so the old CA leaves the trust bundle. A host that was offline holds it back until its certificate expires. |

Then the same thing repeats with the next CA. Keep a ping running across it and none of its packets are lost:

```bash
docker compose exec laptop ping 100.64.0.3
docker compose logs -f controller | grep -i "ca "
```

For a real deployment, drop the `-ca-ttl`, `-cert-ttl` and `-rotate-*` flags. The defaults are a 10-year CA, 30-day certificates, and a rotation starting 90 days before the CA expires.

## Flags

| Flag | Default | Role |
|---|---|---|
| `-role` | | `controller` or `host` |
| `-controller` / `-controller-addr` | `controller@controller` / `controller` | Both: the controller's Ergo node name and host |
| `-network` | `100.64.0.0/24` | controller |
| `-data` | `/var/lib/nebula` | controller: where CAs and leases are kept |
| `-ca-ttl` / `-cert-ttl` | 10 years / 30 days | controller |
| `-rotate-before` / `-rotate-stage` / `-rotate-check` | 90 days / 24h / 1h | controller |
| `-http-port` | 8095 | controller: status API |
| `-groups` | | host: extra groups to ask for (every host gets `host`) |
| `-unsafe-allow` | | controller: comma-separated networks hosts may be gateways to |
| `-unsafe` | | host: comma-separated networks this host is a gateway to |
| `-masquerade` | true | host (gateway): masquerade forwarded traffic |
| `-route-unsafe` | true | host: reach the gateways' networks through them |
| `ERGO_COOKIE` env | `nebula-managed` | Both |
