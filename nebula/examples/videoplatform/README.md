# Video platform: live and VOD encoding and packaging over Nebula

A live and VOD encoding and packaging platform built on Ergo. Its nodes sit on three networks that can't reach each other. They need no certificates or VPN setup: they enroll with the hub, and from then on everything travels inside Nebula.

```
  net_c (10.202.0.0/24)       net_a (10.200.0.0/24)         net_b (10.201.0.0/24)
 ┌────────────────────┐     ┌────────────────────┐        ┌──────────────────────┐
 │ api       :8090    │     │ transcoder         │        │ packager      :8080  │
 │ jobs, scheduler,   │     │ ffprobe, ffmpeg    │        │ Shaka Packager       │
 │ worker registry    │     │ (Ergo ports)       │        │ (Ergo port)          │
 └─────────┬──────────┘     └─────────┬──────────┘        └──────────┬───────────┘
           │                          │                              │
           └──────────────────────────┼──────────────────────────────┘
                              ┌───────┴───────┐
                              │      hub      │  signer, Nebula lighthouse and relay
                              └───────────────┘  (on all three networks)

  Inside Nebula: Ergo calls between api and workers, live MPEG-TS over UDP
  transcoder → packager, VOD renditions over HTTP packager ← transcoder.
```

## Roles

| Role | What it runs | Listens on |
|------|--------------|------------|
| `hub` | Nebula signer (issues certificates and addresses), lighthouse and relay. No tun device. | Ergo `:11144`, Nebula `:4242/udp` (underlay) |
| `api` | HTTP API, job scheduler, and a registry of workers | HTTP `:8090` (published) |
| `transcoder` | Runs ffprobe and ffmpeg as Ergo ports. Each job runs in its own process. | HTTP `:8081`, Nebula only: VOD renditions for packagers |
| `packager` | Runs Shaka Packager as an Ergo port. Each job runs in its own process. | UDP `5000-5099`, Nebula only: live streams. HTTP `:8080` (published): DASH/HLS output |

**Finding workers.** The hub's signer publishes the Nebula membership: every enrolled node and its groups. A node's group is its role. The api's registry watches that membership to find transcoders and packagers. It pings them every 3s for their load and hands jobs to the least busy live worker. A worker runs at most `-slots` jobs (default 2). When every worker is full, jobs wait in `queued`.

## Jobs

Every job, live or VOD, is packaged in both **HLS and DASH**: the job's `playlist` is the HLS master playlist (`master.m3u8`) and its `manifest` is the DASH MPD (`manifest.mpd`), next to each other under `http://localhost:8080/<id>/`. Its `player` is a web page that plays either (see [Playing](#playing)).

**Live** (`"type": "live"`):
1. The transcoder probes the input.
2. The api opens a stream on a packager. The packager picks a UDP port from its range and starts Shaka on its Nebula address.
3. The transcoder runs ffmpeg in real time. ffmpeg encodes every rendition, plus audio if the input has any, into one MPEG-TS stream and sends it over UDP inside Nebula.
4. Shaka writes live HLS and DASH with a DVR window. Segments are named by media time.
5. The job runs until you stop it. A file input with `loop: false` ends at the end of the file.

States: `queued → probing → starting → live` (`ended` when the source ends).

**VOD** (`"type": "vod"`):
1. The transcoder probes the input, then encodes one MP4 per rendition plus an audio MP4 at full speed.
2. The packager fetches the files from the transcoder's web server over Nebula.
3. Shaka packages them into VOD HLS (`#EXT-X-PLAYLIST-TYPE:VOD`) and a static DASH MPD, over the same segment files: an init segment and numbered 2s segments per stream. Every player reads that layout, including ffmpeg-based ones (ffplay, mpv, VLC).
4. The transcoder's intermediate files are then removed.

States: `queued → probing → transcoding → packaging → ready`.

**Failures:**
- The api monitors every process that runs a job stage, over Nebula, using Ergo remote monitors.
- If a worker node is lost or shut down, the job is rescheduled on another worker, up to 3 attempts. It goes back to the same worker if that is the only one.
- A bad input or a failing tool fails the job. The reason is in `error`.
- In a live job, ffmpeg is restarted up to 5 times. Shaka is restarted at once each time it exits, and fails the job after 5 exits within 5 minutes. Segments are named by media time, so a new Shaka never overwrites segments players are fetching. While Shaka is down, the stream's packets are lost.
- Each job process also monitors the api. If the api goes away, the job stops instead of being orphaned.

## API

```
POST   /jobs        submit a job
GET    /jobs        list jobs, newest first
GET    /jobs/{id}   one job: state, placement, probe, progress, playback URLs ("player", "playlist", "manifest")
DELETE /jobs/{id}   stop a running job; for a finished one, delete it and its output
GET    /workers     transcoders and packagers: load, liveness, Nebula path (direct/relayed)
GET    /play/{id}   web player for the job (Shaka Player): ?format=hls|dash, ?embed=1 for an iframe
GET    /health
```

Job fields:

| Field | Default | |
|-------|---------|-|
| `type` | required | `live` or `vod` |
| `input` | required | A file path on the transcoder, or a URL. VOD accepts `http(s)`. Live also accepts `rtmp(s)`, `rtsp`, `srt` and `udp`. |
| `loop` | `false` | Live only: loop a file input forever |
| `renditions` | `[{"height":360,"bitrate":"800k"}]` | Up to 5. Height is even, 144 to 2160. Bitrate uses ffmpeg syntax (`800k`, `2M`). Width follows the aspect ratio. |
| `segment_duration` | `2` | Seconds, 1 to 10. ffmpeg forces a key frame at every segment boundary. |
| `window` | `60` | Live only: DVR window in seconds |

## Run

From this directory (`examples/videoplatform`):

```bash
docker compose up --build
```

The image includes one input, generated at build time: `/media/testsrc.mp4`, a 720p test pattern with a tone, 30s. Any other input is a URL the transcoder fetches.

```bash
# Wait for both workers: "alive": true, "path": "relayed"
curl localhost:8090/workers

# VOD from a URL: Big Buck Bunny (AV1 360p, 10s, no audio)
curl -XPOST localhost:8090/jobs -d '{"type":"vod",
  "input":"https://test-videos.co.uk/vids/bigbuckbunny/mp4/av1/360/Big_Buck_Bunny_360_10s_1MB.mp4"}'

# VOD: two renditions + audio
curl -XPOST localhost:8090/jobs -d '{"type":"vod","input":"/media/testsrc.mp4",
  "renditions":[{"height":720,"bitrate":"2500k"},{"height":360,"bitrate":"800k"}]}'

# Live: loop a file as a live source
curl -XPOST localhost:8090/jobs -d '{"type":"live","input":"/media/testsrc.mp4","loop":true}'

curl localhost:8090/jobs/<id>          # state, progress, and "player", "playlist", "manifest"
open http://localhost:8090/play/<id>    # play it in the browser
ffplay http://localhost:8080/<id>/master.m3u8
curl -XDELETE localhost:8090/jobs/<id>  # stop; again to delete the output
```

To watch a live job move to another packager, run `docker compose restart packager`. The api logs `live -> queued rescheduling`, and the job is `live` again shortly after on a new UDP port.

## Playing

Each job's `player` URL (`http://localhost:8090/play/<id>`) is a page with [Shaka Player](https://github.com/shaka-project/shaka-player). It waits until the job has something to play, then plays it, with buttons to switch between HLS and DASH.

**Embedding.** Add `?embed=1` and the page is only the player, filling its frame. Put it in an iframe on any site:

```html
<iframe src="http://localhost:8090/play/<id>?embed=1&format=hls" width="960" height="540"
        frameborder="0" allow="autoplay; fullscreen" allowfullscreen></iframe>
```

The player page shows this snippet for its job. The playlists also work in any other HLS or DASH player: the packager sends CORS headers, including for range requests, and the streaming content types.

**From another machine.** Job links use `localhost` by default. Set where browsers reach the api and the packager:

```bash
API_URL=http://media.example.com:8090 PUBLIC_URL=http://media.example.com:8080 docker compose up --build
```

## Code

```
cmd/node/     main: flags, the four roles, their Nebula options and firewalls
protocol/     what the api and the workers say to each other
api/          HTTP API, scheduler, worker registry, www/ (the player page)
transcoder/   transcoding worker: ffprobe and ffmpeg as Ergo ports
packager/     packaging worker: Shaka Packager as an Ergo port, output web server
media/        ffprobe and the ffmpeg command lines
```

## Network

- **Underlay.** Each member container makes the other subnets `unreachable`, because Docker Desktop would otherwise route between bridge networks. Members reach only the hub: Ergo on `hub:11144` for enrollment, and Nebula on `hub:4242`. Everything else between nodes goes through Nebula and is relayed by the hub. `/workers` shows the path.
- **Nebula firewall.** Members don't use allow-all. Each role opens only what the others use, and only to the roles that use it:

  | Member | Inbound |
  |--------|---------|
  | all | ICMP; TCP 11144 (Ergo) from any member |
  | packager | UDP `5000-5099` from group `transcoder` |
  | transcoder | TCP 8081 from group `packager` |

  For example, the api can call the transcoder over Ergo but can't fetch its files.

- **UDP port range.** Live streams arrive on a fixed range (`-udp-ports`, default `5000-5099`), so a single firewall rule covers them all.
  - Shaka binds the port itself, so the packager can't hand it a socket.
  - Instead the packager starts at a random port in the range, test-binds it, and moves on while the port is in use.
  - It releases the test socket for Shaka and keeps the port reserved while the stream runs. That covers the moments a stream's port is unbound: while its Shaka starts or restarts.
  - Shaka binds the Nebula address, not `0.0.0.0`, so the stream ports don't exist on the underlay at all.
- **MTU.** `pkt_size=1316` (7 MPEG-TS packets) makes 1344-byte IP packets, which is over Nebula's default tun MTU of 1300. Members set `MTU: 1400`, which still fits a 1500-byte underlay with Nebula's overhead.
- Certificates last 2 minutes, so you can watch them renew. Every 80s each node re-enrolls and reloads Nebula in place, while streams keep running.
- Nebula logs `Failed to write outgoing packet` and `Failed to send handshake message` now and then. That is Nebula still trying to punch a direct path into a subnet this example blocked.

## Limits of the example

- The api keeps jobs in memory. Restarting it loses them, and the running job processes stop because they monitor the api.
- Inputs are files on the transcoder or URLs it can reach. Nothing uploads media.
- A Shaka restart or a reschedule starts the live playlists afresh: the DVR window starts over. A reschedule to another packager also loses what was in flight.
