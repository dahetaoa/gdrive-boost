# gdrive-boost

[简体中文](README.md) | English

Proxy-free direct Google Drive download accelerator for OpenList, built for mainland China broadband to saturate gigabit lines without a VPN or proxy.

The Google Drive API (`www.googleapis.com`) does not throttle single connections, but cross-border latency and congestion from mainland China typically cap a single direct stream to `1–3 MiB/s`. Deployed alongside OpenList on the same host or LAN, `gdrive-boost` (`v10.3`) uses a process-wide deterministic state-machine scheduler to fetch HTTP `Range` slices concurrently across direct Google GFE HTTP/3 (QUIC) and APAC GCP HTTP/2 (TCP) endpoints, reassembling them in RAM via zero-disk `sparse-memfd` + `sendfile` + `FALLOC_FL_PUNCH_HOLE` to saturate gigabit broadband while eliminating multi-stream `403 rateLimitExceeded` stalls.

**Who this is for**

- **OpenList / WebDAV users** — Configure as the GoogleDrive storage `down_proxy_url` for direct browser downloads and 302-following players/mounters such as Infuse, VidHub, Kodi, PotPlayer, VLC, and rclone
- **NAS / soft-router / low-memory hosts** — Zero disk writes (no SSD wear), `~30 MiB` idle RSS, and automatic cgroup/RAM scaling on `<= 512 MiB` containers or VPS instances

---

## Key Features (v10.3)

- **Elastic Dual-Track Concurrency & Sub-400ms Start-up**:
  - Start-up: TCP covers every prefix byte from offset `0` while dual-track distinct-IP HTTP/3 racers sprint the head slice with `64 KiB` micro-probes, delivering first byte in **`370–430 ms`**;
  - Steady-state: Cruises efficiently on HTTP/2 when TCP saturates the line, automatically wakes primed HTTP/3 lanes when per-connection throughput drops during peak hours, and redials persistently slow TCP 5-tuples onto fresh source ports at zero Drive quota cost; verifies `www.googleapis.com` TLS certificates on all connections.
- **Global 60-Second Quota Window Governance (Zero 403 Under Concurrency)**:
  - Aligned with Google Drive's fixed 60-second query-cost window (`requestBudget` hard ceiling of `1,350 req/60s`, `20 req/s` sustained, `150` burst), dynamically scaling chunk service duration with active reader count; sheds bulk speculation under high quota pressure while preserving emergency frontier rescue (**0 HTTP 403s across 4-way concurrent full downloads**).
- **Zero-Disk Sparse `memfd` & Adaptive Backpressure**:
  - Streams downstream via Linux `memfd_create` + `sendfile` zero-copy and punches `2 MiB` holes (`FALLOC_FL_PUNCH_HOLE`) immediately after delivery—transferring 100 GiB remuxes with **0 bytes of disk writes** and bounded memory; appends `128 KiB TailPad` with bounded drain to eliminate end-of-range stalls; includes sustained slow-writer backpressure and 8-second debounced `GC + FreeOSMemory`.
- **Seamless OpenList Integration & Zero-Gap 401 Rotation**:
  - Full support for `GET`, `HEAD`, `Range`, `If-Range`, and cross-chunk strong `ETag` verification; active-window OpenList link keepalive (auto-sleeps after 20 minutes of inactivity), zero-gap `401` credential refresh that keeps validated `206` streams flowing, and persistent `node-memory.json` throughput hints across restarts.

---

## Benchmarks

Tested on mainland China direct broadband (no proxy), `GOMEMLIMIT=144MiB`, with full byte-for-byte `SHA-256` verification:

| Workload | Measured Result (v10.3) |
| --- | --- |
| **Warm Ramp-up** | First byte **`372–438 ms`**, `16 MiB` in **`0.74–0.92 s`**, `64 MiB` in **`1.17–1.42 s`** |
| **1 GiB Offset Seek (256 MiB)** | First byte **`~398 ms`**, **`50–80 MiB/s`** avg (varies by time-of-day) |
| **Single-Stream 2.00 GiB** | **`111–128 MiB/s`** (`930–1,072 Mbps` avg, **`125–140 MiB/s`** steady-state), **`0.0%–0.9%`** server steady-state 100ms zero-buckets |
| **4-Way Concurrent 2.00 GiB (8 GiB)** | **`124–138 MiB/s`** aggregate, 4/4 `SHA-256` PASS, **`0` HTTP 403s** (`1,130–1,297 <= 1,350` peak requests/60s) |
| **Footprint & Throttling** | **`0 B`** disk writes, **`4.0–5.9 CPU·s/GiB`**, **`68–155 MiB`** peak RSS, **`~27–34 MiB`** idle RSS after 8s debounce; **`1.08×–1.27×`** over-read under sustained `10 MiB/s` client cap; **0 OOM** in `256 MiB` swap-disabled cgroup |

---

## Deployment

### 1. Build

Requires Go `1.22+`:

```bash
git clone https://github.com/dahetaoa/gdrive-boost.git
cd gdrive-boost
go test -race ./...
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o gdrive-boost .
```

### 2. Install & Run (systemd)

```bash
install -m 755 gdrive-boost /usr/local/bin/gdrive-boost
install -m 755 scripts/gdrive-patrol.py /usr/local/bin/gdrive-patrol
mkdir -p /etc/gdrive-boost /var/lib/gdrive-boost /var/log/gdrive-boost
cp ip-lists/*.txt /etc/gdrive-boost/
cp deploy/99-z-gdrive-udp-boost.conf /etc/sysctl.d/ && sysctl --system

# Write your OpenList API token (mode 600)
printf 'OPENLIST_TOKEN=YOUR_OPENLIST_API_TOKEN\n' > /etc/gdrive-boost/openlist.env
chmod 600 /etc/gdrive-boost/openlist.env

cp deploy/gdrive-boost.service.example /etc/systemd/system/gdrive-boost.service
cp deploy/gdrive-patrol.service deploy/gdrive-patrol.timer /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now gdrive-boost gdrive-patrol.timer
```

### 3. OpenList Configuration & Direct Routing

1. In OpenList GoogleDrive storage settings:
   - Set `down_proxy_url` to `http://<host-ip>:5249`
   - Set `webdav_policy` to `use_proxy_url`
2. **Direct-connection routing**: If your router or host runs a transparent proxy, add the IP ranges in `ip-lists/` and IPv6 traffic to your direct bypass rules so requests do not get routed through the proxy.

### 4. Manual IP Scan & Patrol

The systemd timer refreshes endpoints twice daily, or you can scan manually for your ISP:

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
| `-openlist-token` / `OPENLIST_TOKEN` | — | OpenList API token (recommended via `/etc/gdrive-boost/openlist.env`) |
| `-tcp-file` | `/etc/gdrive-boost/direct-ips.txt` | Direct APAC GCP IPv4 TCP endpoint list |
| `-h3v4-file` / `-h3v6-file` | `/etc/gdrive-boost/direct-h3-v4.txt` / `v6.txt` | Direct Google IPv4 / IPv6 HTTP/3 endpoint lists |
| `-req-rate` / `-req-burst` | `20` / `150` | Global sustained Drive request rate (req/s) and burst credits (`1,350/60s` hard ceiling) |
| `-h3-warm-kib` / `-h3-warm-seconds` | `512` / `300` | Idle H3 public Discovery warm probe size (KiB) and duration after last download (`0` off, `-1` always) |
| `-node-memory` | `/var/lib/gdrive-boost/node-memory.json` | Persistent TCP body-rate hint file (empty disables) |
| `-window-mb` | `1536` | Per-session maximum logical lookahead window (MiB) |
| `-resident-mb` / `-global-resident-mb` | `0` (auto `768` / `1024`, auto-scales on small hosts) | Per-session and process-wide `memfd` physical backing caps (MiB) |
| `-max-slots` / `-spec-slots` | `112` / `24` | Global active upstream request slot cap and speculative/rescue slot cap |
| `-perf-log` / `-perf-log-dir` | `true` / `/var/log/gdrive-boost` | Enable per-second performance telemetry and streaming JSONL persistence |
| `-perf-log-interval` / `-perf-log-stdout` | `1s` / `true` | Telemetry sampling interval and compact per-second stdout progress lines |
| `-perf-log-max-mb` / `-perf-log-max-files` | `256` / `30` | Disk retention cap (MiB) and max file count with automatic rotation |

### Endpoints & Clients

- `GET /healthz` — Liveness check
- `GET /stats` — Version, active downloads, `spool` mode, 60-second quota high-water mark (`peak_requests_60s`), and per-endpoint TTFB, throughput, state, and reuse stats across all tracks
- `GET /metrics` — Recent 20 download summaries (throughput, first-byte latency, peak memory, CPU cost, and HTTP/3 share, matched via `X-Download-ID`)
- `GET /perf` — Active and recent download performance reports (`?limit=N&include_samples=1`)
- `GET /perf/latest` / `GET /perf/<download_id>` — Complete per-download report covering initiation latencies, every-second throughput/track/buffer/CPU/RSS/GC/FD time series, ramp milestones, per-IP breakdowns, and scheduler events
- **WebDAV clients**: Works directly with Infuse, VidHub, Kodi, PotPlayer, VLC, rclone, and RaiDrive; for `rclone mount`, use `--vfs-cache-mode full --vfs-read-chunk-size 64M --vfs-read-chunk-streams 0`

---

## Project Structure

```text
.
├── main.go                             # Entry point, CLI flags, host-aware memory limits & hot-reload loop
├── scheduler.go / runtime_scheduler.go # Deterministic single-goroutine Step(state, event)->effects & runtime
├── opening.go / ranges.go / rescue.go  # Dual-track opening sprint, rate-proportional chunking, permits & rescue
├── request_budget.go                   # Global 60-second sliding-window quota limiter & priority admission
├── attempt.go / lane.go / endpoint.go  # Upstream Range execution, 128KiB TailPad drain, H2/QUIC pools & scoring
├── download_http.go / openlist.go      # Downstream streaming, 8s idle GC, OpenList keepalive & zero-gap 401 refresh
├── spool.go / spool_linux.go           # Zero-copy sparse-memfd / segmented-memfd buffer & hole-punching
├── perflog.go / perf_throughput.go     # Per-second telemetry, 100ms smoothness buckets & async JSONL writer
├── scripts/gdrive-patrol.py            # Direct endpoint patrol, ranking, and HTTP/3 scanner
├── ip-lists/                           # Direct APAC TCPv4 and Google HTTP/3 IPv4/IPv6 endpoint lists
└── deploy/                             # systemd service template, patrol timer, and UDP buffer sysctl config
```
