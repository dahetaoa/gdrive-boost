#!/usr/bin/env python3
"""
gdrive-patrol v3.0: Multi-Region & 3-Track Google Front End (GFE) Direct IP Patrol for Mainland China.
Improvements over v2:
  1. Never backfills failed probes with fake 999ms seeds — keeps previous healthy pool if live passes < min_healthy!
  2. Verifies genuine TLS SNI=www.googleapis.com + HTTP/1.1 204/200 on /generate_204 for TCPv4.
  3. Also health-checks H3v4 and H3v6 pools via curl --http3-only (if curl supports HTTP/3), sorting by measured latency
     and pruning dead nodes only when sufficient healthy nodes remain.
  4. Strictly checks scp/ssh exit codes before claiming Proxy sync succeeded.
"""
import concurrent.futures
import os
import random
import socket
import ssl
import subprocess
import sys
import time

REGION_SUBNETS = {
    "HK": [
        "34.92.38", "34.92.120", "34.92.203", "34.96.162", "34.96.225",
        "34.150.9", "34.150.39", "34.150.88", "35.220.194", "35.241.74", "35.241.91",
    ],
    "TW": [
        "34.80.118", "34.80.236", "34.81.129", "34.81.145", "35.194.251", "35.229.190",
    ],
    "JP": [
        "34.84.50", "34.85.51", "34.146.122",
    ],
    "SG": [
        "34.87.40", "34.87.126",
    ],
}

SEED_IPS = {
    "HK": ["34.150.39.53", "34.92.203.29", "34.150.9.172", "35.220.194.245", "34.96.225.130", "34.92.38.158", "35.241.91.240"],
    "TW": ["35.194.251.131", "34.81.129.245", "34.81.145.41", "34.80.236.135"],
    "JP": ["34.85.51.85", "34.84.50.82", "34.146.122.44"],
    "SG": ["34.87.40.206"],
}

QUOTAS = {"HK": 8, "TW": 4, "JP": 3, "SG": 1}
MIN_HEALTHY_TCP = 8
OUT_FILE = "/etc/gdrive-boost/direct-ips.txt"
H3V4_FILE = "/etc/gdrive-boost/direct-h3-v4.txt"
H3V6_FILE = "/etc/gdrive-boost/direct-h3-v6.txt"
HOSTS_OUT = "/etc/gdrive-boost/gdrive-direct-hosts.txt"


def build_ssl_ctx():
    ctx = ssl.create_default_context()
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    return ctx


SSL_CTX = build_ssl_ctx()


def probe_tcp_gfe(ip: str, region: str):
    """Verify TCP + TLS SNI=www.googleapis.com + cert validity + HTTP/1.1 HEAD /generate_204 latency."""
    rtts = []
    for _ in range(2):
        t0 = time.monotonic()
        try:
            with socket.create_connection((ip, 443), timeout=1.6) as raw:
                with SSL_CTX.wrap_socket(raw, server_hostname="www.googleapis.com") as tls_sock:
                    tls_sock.settimeout(2.0)
                    req = (
                        b"HEAD /generate_204 HTTP/1.1\r\n"
                        b"Host: www.googleapis.com\r\n"
                        b"User-Agent: gdrive-patrol/3.0\r\n"
                        b"Connection: close\r\n\r\n"
                    )
                    tls_sock.sendall(req)
                    data = tls_sock.recv(256)
                    if not data.startswith(b"HTTP/1.1 "):
                        return None
                    code = int(data.split(b" ", 2)[1])
                    if code not in (200, 204):
                        return None
            rtts.append((time.monotonic() - t0) * 1000.0)
        except Exception:
            return None
    avg_ms = sum(rtts) / len(rtts)
    return (ip, region, avg_ms)


def probe_h3_gfe(ip: str):
    """Verify genuine HTTP/3 (QUIC UDP 443) HEAD /generate_204 latency using curl --http3-only."""
    try:
        p = subprocess.run(
            [
                "curl", "-sS", "--http3-only", "--max-time", "2.5",
                "-I", "-o", "/dev/null",
                "-w", "%{http_code}|%{time_total}",
                "--resolve", f"www.googleapis.com:443:{ip}",
                "https://www.googleapis.com/generate_204",
            ],
            capture_output=True,
            text=True,
            timeout=3.5,
        )
        if p.returncode != 0 or "|" not in p.stdout:
            return None
        code, tot = p.stdout.strip().split("|", 1)
        if code not in ("200", "204"):
            return None
        return (ip, float(tot) * 1000.0)
    except Exception:
        return None


def patrol_h3_file(file_path: str, label: str, min_keep: int = 8):
    if not os.path.exists(file_path):
        return
    ips = []
    with open(file_path) as f:
        for line in f:
            s = line.split("#", 1)[0].strip()
            if s and s not in ips:
                ips.append(s)
    if not ips:
        return
    healthy = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:
        futs = [ex.submit(probe_h3_gfe, ip) for ip in ips]
        for f in concurrent.futures.as_completed(futs):
            res = f.result()
            if res is not None:
                healthy.append(res)
    if len(healthy) < min_keep:
        print(f"[gdrive-patrol:{label}] only {len(healthy)}/{len(ips)} healthy (<{min_keep}), keeping existing pool", file=sys.stderr)
        return
    healthy.sort(key=lambda x: x[1])
    ts = time.strftime("%Y-%m-%d %H:%M:%S %Z")
    lines = [
        f"# Auto-verified by gdrive-patrol v3.0 ({label}) at {ts}",
    ] + [f"{ip}  # h3_204_ms={ms:.1f}" for ip, ms in healthy]
    tmp = file_path + ".tmp"
    with open(tmp, "w") as f:
        f.write("\n".join(lines) + "\n")
    os.replace(tmp, file_path)
    print(f"[gdrive-patrol:{label}] refreshed {len(healthy)}/{len(ips)} healthy H3 endpoints (fastest={healthy[0][0]} {healthy[0][1]:.0f}ms)")


def generate_tcp_candidates():
    rng = random.Random()
    tasks = []
    seen = set()
    for reg, seeds in SEED_IPS.items():
        for ip in seeds:
            if ip not in seen:
                seen.add(ip)
                tasks.append((ip, reg))
    for reg, prefixes in REGION_SUBNETS.items():
        for pfx in prefixes:
            hosts = rng.sample(range(2, 254), 28)
            for h in hosts:
                ip = f"{pfx}.{h}"
                if ip not in seen:
                    seen.add(ip)
                    tasks.append((ip, reg))
    return tasks


def main():
    t_start = time.monotonic()
    candidates = generate_tcp_candidates()
    by_region = {"HK": [], "TW": [], "JP": [], "SG": []}

    with concurrent.futures.ThreadPoolExecutor(max_workers=64) as ex:
        futs = [ex.submit(probe_tcp_gfe, ip, reg) for ip, reg in candidates]
        for f in concurrent.futures.as_completed(futs):
            res = f.result()
            if res is not None:
                ip, reg, ms = res
                by_region[reg].append((ms, ip))

    selected = []
    summary_parts = []
    # Strictly pick ONLY genuinely verified live passes — NEVER backfill dead seeds!
    for reg in ("HK", "TW", "JP", "SG"):
        arr = sorted(by_region[reg], key=lambda x: x[0])
        picked = arr[:QUOTAS[reg]]
        for ms, ip in picked:
            selected.append((reg, ip, ms))
        summary_parts.append(f"{reg}={len(picked)}")

    if len(selected) < MIN_HEALTHY_TCP:
        print(f"[gdrive-patrol] only {len(selected)} genuine healthy TCP GFE IPs (<{MIN_HEALTHY_TCP}), preserving previous pool", file=sys.stderr)
        return 1

    os.makedirs(os.path.dirname(OUT_FILE), exist_ok=True)
    ts = time.strftime("%Y-%m-%d %H:%M:%S %Z")
    lines = [
        f"# Auto-generated by gdrive-patrol v3.0 at {ts}",
        "# Multi-region verified GFE pool (HK + TW + JP + SG, zero dead-seed backfill)",
    ]
    ip_only = []
    for reg, ip, ms in selected:
        lines.append(f"{ip}  # {reg} tls+http_ms={ms:.1f}")
        ip_only.append(ip)

    tmp_file = OUT_FILE + ".tmp"
    with open(tmp_file, "w") as f:
        f.write("\n".join(lines) + "\n")
    os.replace(tmp_file, OUT_FILE)

    # Also verify & sort H3v4 and H3v6 pools in place (preserving previous pool if transient drop)
    patrol_h3_file(H3V4_FILE, "h3v4", min_keep=10)
    patrol_h3_file(H3V6_FILE, "h3v6", min_keep=8)

    # Publish ONLY top-4 fastest verified TCP IPs to Proxy DNS hosts
    fastest_dns_ips = [ip for _, ip, _ in sorted(selected, key=lambda x: x[2])[:4]]
    dns_ip_joined = " ".join(fastest_dns_ips)
    hosts_lines = [
        f"# Google Drive & Google APIs China Mainland Low-Latency DNS Pool (Top-4 verified, {ts})",
        f"full:www.googleapis.com {dns_ip_joined}",
        f"full:oauth2.googleapis.com {dns_ip_joined}",
        f"full:drive.usercontent.google.com {dns_ip_joined}",
        f"full:content.googleapis.com {dns_ip_joined}",
        f"full:content-storage-download.googleapis.com {dns_ip_joined}",
        f"full:dl.google.com {dns_ip_joined}",
        "domain:googleusercontent.com 142.251.2.100 172.217.199.155 74.125.137.155 172.217.217.164 2607:f8b0:400e:c0c::200e 2607:f8b0:400e:c06::2004",
    ]
    tmp_hosts = HOSTS_OUT + ".tmp"
    with open(tmp_hosts, "w") as f:
        f.write("\n".join(hosts_lines) + "\n")
    os.replace(tmp_hosts, HOSTS_OUT)

    sync_key = os.environ.get("GDRIVE_PROXY_SYNC_KEY", "/etc/gdrive-boost/proxy_sync_ed25519")
    proxy_host = os.environ.get("GDRIVE_PROXY_HOST", "root@192.168.1.2")
    sync_status = "skipped(no key)"
    if os.path.exists(sync_key):
        scp_res = subprocess.run(
            [
                "scp", "-q", "-i", sync_key, "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=accept-new",
                HOSTS_OUT, f"{proxy_host}:/etc/honk/gdrive-direct-hosts.txt",
            ],
            check=False,
        )
        if scp_res.returncode != 0:
            print(f"[gdrive-patrol] scp to Proxy failed (rc={scp_res.returncode}), skipping reload", file=sys.stderr)
            return 1
        ssh_res = subprocess.run(
            [
                "ssh", "-i", sync_key, "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=accept-new",
                proxy_host, "systemctl reload honk-core || systemctl restart honk-core",
            ],
            check=False,
        )
        if ssh_res.returncode != 0:
            print(f"[gdrive-patrol] Proxy honk-core reload failed (rc={ssh_res.returncode})", file=sys.stderr)
            return 1
        sync_status = "synced+reloaded"

    dur = time.monotonic() - t_start
    print(f"[gdrive-patrol] refreshed {len(selected)} TCP IPs ({', '.join(summary_parts)}) in {dur:.1f}s (proxy={sync_status}): {', '.join(ip_only[:6])}...")
    return 0


if __name__ == "__main__":
    sys.exit(main())
