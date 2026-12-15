# Managed Nebula

A self-hosted managed Nebula network: one controller runs it, hosts just join. There's no application code. The hosts get a `nebula1` interface, and any program can use it.

| Role | What it does |
|---|---|
| `controller` | Certificate authority (enrollment, renewal, automatic CA rotation), lighthouse and relay. Its CAs and address leases are kept on a volume. Serves a read-only status API. |
| `host` | Enrolls with the controller, with no certificates to configure, and keeps its Nebula interface up, renewing as it goes. |

The compose file runs a controller and two hosts, `laptop` and `server`, on networks that can't reach each other.

```bash
docker compose up --build
```

## Using the network

The hosts reach each other by their Nebula addresses:

```bash
docker compose exec laptop ping 100.64.0.3
docker compose exec server ip addr show nebula1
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
| `ERGO_COOKIE` env | `nebula-managed` | Both |
