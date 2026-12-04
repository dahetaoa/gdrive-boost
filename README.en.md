# gdrive-boost

[简体中文](README.md) | English

Proxy-free direct Google Drive download accelerator for OpenList, built for mainland China broadband to saturate gigabit lines without a VPN or proxy

The Google Drive API (`www.googleapis.com`) does not throttle single connections, but cross-border packet loss and latency from mainland China typically cap a single direct connection to 1–3 MiB/s. Deployed alongside OpenList on the same host or LAN, `gdrive-boost` pulls Range chunks concurrently across direct Google GFE / APAC GCP endpoints and reassembles them into a single HTTP stream, reaching gigabit throughput with low CPU and memory usage

**Who this is for**

- **OpenList / WebDAV users** — Configure as the GoogleDrive storage `down_proxy_url` for direct browser downloads and 302-following clients such as Infuse, VidHub, Kodi, PotPlayer, VLC, and rclone
- **NAS / soft-router hosts** — Sustains full gigabit throughput within 2 vCPU and `GOMEMLIMIT=64MiB` without bloating the kernel page cache

---

## Features

- **Mainland China Direct Multi-Track Fetching**: Connects directly to reachable Google GFE IPv4/IPv6 (HTTP/3) and APAC GCP IPv4 (TCP) endpoints without any proxy; HTTP/3 delivers fast start-up and smoothly hands off to multi-stream TCP cruise, verifying `www.googleapis.com` TLS certificates on every request
- **OpenList & WebDAV Integration**: Serves browser downloads and WebDAV 302 redirects directly without routing file bodies through OpenList; supports `GET`, `HEAD`, `Range`, `If-Range`, and strong `ETag` verification
- **Low Overhead & Anti-Stall Scheduling**: Combines zero-copy `memfd` + `sendfile` hot buffers with `O_DIRECT` deep lookahead to avoid page-cache pressure; demotes slow paths and preemptively shifts frontier chunks for smooth 4K playback and fast large-file transfers
- **Automatic Direct-IP Patrol & Hot Reload**: Includes `scripts/gdrive-patrol.py` to scan and periodically health-rank reachable direct IPs using live throughput stats; the server hot-reloads IP lists every 15 seconds without restarts

---

## Benchmarks

Tested on mainland China direct broadband (no proxy), pinned to 2 vCPU, `GOMEMLIMIT=64MiB`, with full `SHA-256` verification

| Workload | Result |
| --- | --- |
| 16 MiB file | `~2.05 s` |
| 64 MiB file | `~2.34 s` (`~230 Mbps`) |
| 2.00 GiB file | `16.8 – 17.5 s` (`984 – 1,023 Mbps` / `117 – 122 MiB/s` avg, `1,100+ Mbps` steady-state) |
| Ramp-up | `1 MiB` in `0.5 – 0.7 s`, `24 MiB` in `1.1 – 1.5 s` |
| Footprint | `2.6 – 2.7 CPU·s/GiB`, peak RSS `52 – 58 MiB`, body amplification `1.02× – 1.03×` |

---

## Deployment

### 1. Build

```bash
git clone https://github.com/dahetaoa/gdrive-boost.git
cd gdrive-boost
go test -race ./...
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="-s -w" -o gdrive-boost .
```

### 2. Install & Run (systemd)

```bash
install -m 755 gdrive-boost /usr/local/bin/gdrive-boost
install -m 755 scripts/gdrive-patrol.py /usr/local/bin/gdrive-patrol
mkdir -p /etc/gdrive-boost /var/cache/gdrive-boost
cp ip-lists/*.txt /etc/gdrive-boost/
cp deploy/99-z-gdrive-udp-boost.conf /etc/sysctl.d/ && sysctl --system

# Replace YOUR_OPENLIST_API_TOKEN before starting
cp deploy/gdrive-boost.service.example /etc/systemd/system/gdrive-boost.service
cp deploy/gdrive-patrol.service deploy/gdrive-patrol.timer /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now gdrive-boost gdrive-patrol.timer
```

### 3. OpenList Configuration & Direct Routing

1. In OpenList GoogleDrive storage settings:
   - Set `down_proxy_url` to `http://<host-ip>:5249`
   - Set `webdav_policy` to `use_proxy_url`
2. **Direct-connection routing**: If your router or host runs a transparent proxy, add the IP ranges in `ip-lists/` and IPv6 traffic to your direct bypass rules so requests do not get routed through the proxy

### 4. Manual IP Scan & Patrol

The timer refreshes nodes twice daily, or you can scan manually for your ISP:

```bash
python3 scripts/gdrive-patrol.py
python3 scripts/gdrive-patrol.py --scan-v4 -o /etc/gdrive-boost/direct-h3-v4.txt
python3 scripts/gdrive-patrol.py --scan-v6 -o /etc/gdrive-boost/direct-h3-v6.txt
```

---

## Options & Monitoring

### Common Flags

| Flag / Env | Default | Description |
| --- | --- | --- |
| `-listen` | `:5249` | Listen address |
| `-openlist-api` | `http://127.0.0.1:5244` | Local OpenList API base URL |
| `-openlist-token` / `OPENLIST_TOKEN` | — | OpenList API token |
| `-tcp-file` | `/etc/gdrive-boost/direct-ips.txt` | Direct APAC GCP IPv4 TCP endpoint list |
| `-h3v4-file` | `/etc/gdrive-boost/direct-h3-v4.txt` | Direct Google IPv4 HTTP/3 endpoint list |
| `-h3v6-file` | `/etc/gdrive-boost/direct-h3-v6.txt` | Direct Google IPv6 HTTP/3 endpoint list |
| `-spool-dir` | `/var/cache/gdrive-boost` | Deep-window `O_DIRECT` spool directory |
| `-perf-log` | `true` | Enable comprehensive per-second download performance logging |
| `-perf-log-dir` | `/var/log/gdrive-boost` | Directory for streaming JSONL performance logs (empty = memory/stdout only) |
| `-perf-log-interval` | `1s` | Per-second telemetry sampling interval (default `1s`, down to `100ms`) |
| `-perf-log-stdout` | `true` | Print compact per-second throughput and overhead lines to stdout |
| `-perf-log-max-mb` / `-perf-log-max-files` | `256` / `30` | Disk retention cap (MiB) and max file count with automatic rotation/pruning |

### Endpoints & Clients

- `GET /healthz` — Liveness check
- `GET /stats` — Per-endpoint TTFB, live throughput, connection reuse, and success/error counts
- `GET /metrics` — Recent 20 download summaries (including peak resident memory, CPU cost, and HTTP/3 share, matched via `X-Download-ID`)
- `GET /perf` — Active and recent download performance reports (`?limit=N&include_samples=1`)
- `GET /perf/latest` / `GET /perf/<download_id>` — Full per-download performance report covering start-to-finish latencies, every-second throughput/track/buffer/CPU/RSS/GC/goroutine/disk-IO time series, ramp milestones, per-track & per-IP breakdowns, and scheduler events; also streamed live to `<perf-log-dir>/perf-YYYY-MM-DD.jsonl` (`start` / `tick` / `summary` envelopes)
- **WebDAV clients**: Works directly with Infuse, VidHub, Kodi, PotPlayer, VLC, rclone, and RaiDrive; for `rclone mount`, use `--vfs-cache-mode full --vfs-read-chunk-size 64M --vfs-read-chunk-streams 0`

---

## Project Structure

```text
.
├── main.go                          # Server entry, endpoint pools, shared UDP transport, HTTP handlers
├── session.go                       # Concurrent session scheduler, two-tier buffer, stall recovery
├── perflog.go                       # Per-second download performance logger, async JSONL writer & /perf API
├── perflog_linux.go / perflog_other.go # Linux CPU/RSS/Shmem/IO/FD collector and non-Linux fallback
├── spool_linux.go / spool_other.go  # Linux memfd zero-copy and non-Linux fallback
├── main_test.go / perflog_test.go   # Race-tested unit tests and per-second perf-log E2E tests
├── go.mod / go.sum                  # Go dependencies
├── scripts/
│   └── gdrive-patrol.py             # Direct endpoint patrol, ranking, and HTTP/3 scanner
├── ip-lists/
│   ├── direct-ips.txt               # Direct APAC GCP IPv4 TCP endpoints
│   ├── direct-h3-v4.txt             # Direct Google IPv4 HTTP/3 endpoints
│   └── direct-h3-v6.txt             # Direct Google IPv6 HTTP/3 endpoints
└── deploy/
    ├── gdrive-boost.service.example # systemd unit template
    ├── gdrive-patrol.service        # Patrol oneshot unit
    ├── gdrive-patrol.timer          # Twice-daily patrol timer
    └── 99-z-gdrive-udp-boost.conf   # Linux UDP/QUIC buffer sysctl config
```
