#!/usr/bin/env python3
"""
gdrive-patrol: 3-track GFE direct endpoint patrol and standalone H3 scanner.

Usage:
  python3 scripts/gdrive-patrol.py                 # Refresh TCPv4 pool + health-sort H3v4/H3v6 pools
  python3 scripts/gdrive-patrol.py --scan-v4 -o /etc/gdrive-boost/direct-h3-v4.txt
  python3 scripts/gdrive-patrol.py --scan-v6 -o /etc/gdrive-boost/direct-h3-v6.txt
"""
import argparse, concurrent.futures as cf, json, os, random, socket, ssl, subprocess, sys, time, urllib.request

REGION_SUBNETS = {
    "HK": ["34.92.38", "34.92.120", "34.92.203", "34.96.162", "34.96.225", "34.150.9", "34.150.39", "34.150.88", "35.220.194", "35.241.74", "35.241.91"],
    "TW": ["34.80.118", "34.80.236", "34.81.129", "34.81.145", "35.194.251", "35.229.190"],
    "JP": ["34.84.50", "34.85.51", "34.146.122"],
    "SG": ["34.87.40", "34.87.126"],
}
SEED_IPS = {
    "HK": ["34.150.39.53", "34.92.203.29", "34.150.9.172", "35.220.194.245", "34.96.225.130", "34.92.38.158", "35.241.91.240"],
    "TW": ["35.194.251.131", "34.81.129.245", "34.81.145.41", "34.80.236.135"],
    "JP": ["34.85.51.85", "34.84.50.82", "34.146.122.44"],
    "SG": ["34.87.40.206"],
}
QUOTAS = {"HK": 8, "TW": 4, "JP": 3, "SG": 1}
V4_H3_PREFIXES = ["142.251.2", "172.217.199", "172.217.217", "172.253.115", "172.253.117", "172.253.122", "74.125.137", "74.125.142"]
V4_H3_OCTETS = [100, 101, 102, 113, 138, 139, 147, 155, 164, 194, 195, 200]
V6_H3_PREFIXES = [
    "2607:f8b0:4001:c00", "2607:f8b0:4001:c03", "2607:f8b0:4001:c0a", "2607:f8b0:4002:c00",
    "2607:f8b0:4002:c09", "2607:f8b0:4003:c08", "2607:f8b0:4004:c04", "2607:f8b0:4006:801",
    "2607:f8b0:400d:c01", "2607:f8b0:400d:c03", "2607:f8b0:400d:c0b", "2607:f8b0:400e:c02",
    "2607:f8b0:400e:c05", "2607:f8b0:400e:c06", "2607:f8b0:400e:c0a", "2607:f8b0:400e:c0c",
]
OUT_TCP = "/etc/gdrive-boost/direct-ips.txt"
OUT_H3V4 = "/etc/gdrive-boost/direct-h3-v4.txt"
OUT_H3V6 = "/etc/gdrive-boost/direct-h3-v6.txt"

SSL_CTX = ssl.create_default_context()
SSL_CTX.minimum_version = ssl.TLSVersion.TLSv1_2


def extract_ips(text: str):
    return [l.split("#", 1)[0].strip() for l in text.splitlines() if l.split("#", 1)[0].strip()]


def atomic_write(path: str, text: str) -> bool:
    if os.path.exists(path):
        try:
            with open(path) as f:
                if extract_ips(f.read()) == extract_ips(text):
                    return False
        except OSError:
            pass
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        f.write(text)
    os.replace(tmp, path)
    return True


def curl_supports_h3() -> bool:
    try:
        out = subprocess.run(["curl", "-V"], capture_output=True, text=True, timeout=3).stdout
        return "HTTP3" in out or "nghttp3" in out or "quiche" in out
    except Exception:
        return False


def probe_tcp_gfe(ip: str, region: str):
    rtts = []
    req = b"HEAD /generate_204 HTTP/1.1\r\nHost: www.googleapis.com\r\nUser-Agent: gdrive-patrol/3.1\r\nConnection: close\r\n\r\n"
    for _ in range(2):
        t0 = time.monotonic()
        try:
            with socket.create_connection((ip, 443), timeout=1.6) as raw:
                with SSL_CTX.wrap_socket(raw, server_hostname="www.googleapis.com") as s:
                    s.settimeout(2.0)
                    s.sendall(req)
                    data = s.recv(256)
                    if not data.startswith(b"HTTP/1.1 ") or int(data.split(b" ", 2)[1]) not in (200, 204):
                        return None
            rtts.append((time.monotonic() - t0) * 1000.0)
        except Exception:
            return None
    return (ip, region, sum(rtts) / len(rtts))


def probe_h3_gfe(ip: str, timeout_s: float = 2.5):
    try:
        p = subprocess.run(
            ["curl", "-sS", "--http3-only", "--max-time", str(timeout_s), "-I", "-o", "/dev/null",
             "-w", "%{http_code}|%{time_total}", "--resolve", f"www.googleapis.com:443:{ip}",
             "https://www.googleapis.com/generate_204"],
            capture_output=True, text=True, timeout=timeout_s + 1.0,
        )
        if p.returncode != 0 or "|" not in p.stdout:
            return None
        code, tot = p.stdout.strip().split("|", 1)
        return (ip, float(tot) * 1000.0) if code in ("200", "204") else None
    except Exception:
        return None


def patrol_h3_file(file_path: str, label: str, min_keep: int):
    if not os.path.exists(file_path):
        return
    if not curl_supports_h3():
        print(f"[gdrive-patrol:{label}] curl lacks HTTP/3 support, skipping H3 refresh", file=sys.stderr)
        return
    ips = []
    with open(file_path) as f:
        for line in f:
            s = line.split("#", 1)[0].strip()
            if s and s not in ips:
                ips.append(s)
    if not ips:
        return
    with cf.ThreadPoolExecutor(max_workers=12) as ex:
        healthy = [r for r in ex.map(probe_h3_gfe, ips) if r is not None]
    if len(healthy) < min_keep:
        print(f"[gdrive-patrol:{label}] only {len(healthy)}/{len(ips)} healthy (<{min_keep}), keeping existing pool", file=sys.stderr)
        return
    healthy.sort(key=lambda x: x[1])
    hdr = f"# Auto-verified by gdrive-patrol ({label}) at {time.strftime('%Y-%m-%d %H:%M:%S %Z')}\n"
    atomic_write(file_path, hdr + "\n".join(f"{ip}  # h3_204_ms={ms:.1f}" for ip, ms in healthy) + "\n")
    print(f"[gdrive-patrol:{label}] refreshed {len(healthy)}/{len(ips)} H3 endpoints (fastest={healthy[0][0]} {healthy[0][1]:.0f}ms)")


def run_scan_h3(v6: bool, output: str, workers: int, max_ms: float) -> int:
    if not curl_supports_h3():
        print("[gdrive-patrol] error: installed curl does not support --http3-only", file=sys.stderr)
        return 2
    cands = [f"{p}::{s}" for p in V6_H3_PREFIXES for s in ("200a", "200e")] if v6 else [f"{p}.{o}" for p in V4_H3_PREFIXES for o in V4_H3_OCTETS]
    label, t0 = ("h3v6" if v6 else "h3v4"), time.monotonic()
    with cf.ThreadPoolExecutor(max_workers=workers) as ex:
        found = [r for r in ex.map(probe_h3_gfe, cands) if r is not None and r[1] <= max_ms]
    found.sort(key=lambda x: x[1])
    text = f"# Scanned ({label}) at {time.strftime('%Y-%m-%d %H:%M:%S %Z')} ({len(found)}/{len(cands)} reachable)\n"
    text += "\n".join(f"{ip}  # h3_204_ms={ms:.1f}" for ip, ms in found) + "\n"
    if output:
        atomic_write(output, text)
        print(f"[gdrive-patrol:{label}] wrote {len(found)}/{len(cands)} endpoints to {output} in {time.monotonic()-t0:.1f}s")
    else:
        sys.stdout.write(text)
    return 0


def fetch_live_tcp_scores(stats_url: str):
    if not stats_url:
        return {}
    try:
        with urllib.request.urlopen(stats_url, timeout=2.0) as r:
            data = json.loads(r.read().decode())
        scores = {}
        for row in data.get("tcp4", []):
            ip = row.get("ip", "")
            ok = row.get("ok_chunks", 0)
            body = float(row.get("ewma_body_mib_s", 0.0))
            if ip and ok >= 2:
                scores[ip] = body
        return scores
    except Exception:
        return {}


def run_patrol(stats_url: str = "") -> int:
    t0, rng, seen, tasks = time.monotonic(), random.Random(), set(), []
    live_scores = fetch_live_tcp_scores(stats_url)
    for reg, seeds in SEED_IPS.items():
        for ip in seeds:
            if ip not in seen:
                seen.add(ip)
                tasks.append((ip, reg))
    for reg, prefixes in REGION_SUBNETS.items():
        for pfx in prefixes:
            for h in rng.sample(range(2, 254), 28):
                ip = f"{pfx}.{h}"
                if ip not in seen:
                    seen.add(ip)
                    tasks.append((ip, reg))

    by_region = {k: [] for k in QUOTAS}
    with cf.ThreadPoolExecutor(max_workers=64) as ex:
        for res in ex.map(lambda x: probe_tcp_gfe(x[0], x[1]), tasks):
            if res is not None:
                ip, reg, ms = res
                # Closed-loop feedback: penalize IPs proven slow (<1.2 MiB/s) in live /stats, bonus proven fast (>=3.0 MiB/s)
                rank_ms = ms
                if ip in live_scores:
                    if live_scores[ip] < 1.2:
                        rank_ms += 1000.0
                    elif live_scores[ip] >= 3.0:
                        rank_ms *= 0.65
                by_region[reg].append((rank_ms, ms, ip))

    selected, summary = [], []
    for reg, quota in QUOTAS.items():
        picked = sorted(by_region[reg])[:quota]
        selected.extend((reg, ip, ms) for _, ms, ip in picked)
        summary.append(f"{reg}={len(picked)}")
    if len(selected) < 8:
        print(f"[gdrive-patrol] only {len(selected)} healthy TCP GFE IPs (<8), preserving previous pool", file=sys.stderr)
        return 1

    hdr = f"# Auto-generated by gdrive-patrol at {time.strftime('%Y-%m-%d %H:%M:%S %Z')}\n"
    atomic_write(OUT_TCP, hdr + "\n".join(f"{ip}  # {reg} tls+http_ms={ms:.1f}" for reg, ip, ms in selected) + "\n")
    patrol_h3_file(OUT_H3V4, "h3v4", min_keep=10)
    patrol_h3_file(OUT_H3V6, "h3v6", min_keep=8)
    print(f"[gdrive-patrol] refreshed {len(selected)} TCP IPs ({', '.join(summary)}) in {time.monotonic()-t0:.1f}s")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description="GFE direct 3-track patrol and H3 scanner.")
    grp = ap.add_mutually_exclusive_group()
    grp.add_argument("--scan-v4", action="store_true", help="Scan Google IPv4 HTTP/3 candidates")
    grp.add_argument("--scan-v6", action="store_true", help="Scan Google IPv6 HTTP/3 candidates")
    ap.add_argument("-o", "--output", default="", help="Output file for --scan-v4/--scan-v6")
    ap.add_argument("-w", "--workers", type=int, default=16, help="Concurrent H3 scan workers")
    ap.add_argument("--max-ms", type=float, default=1200.0, help="Max H3 latency threshold (ms)")
    ap.add_argument("--stats-url", default="http://127.0.0.1:5249/stats", help="Optional live gdrive-boost /stats URL for closed-loop throughput ranking")
    args = ap.parse_args()
    if args.scan_v4 or args.scan_v6:
        return run_scan_h3(args.scan_v6, args.output, args.workers, args.max_ms)
    return run_patrol(args.stats_url)


if __name__ == "__main__":
    sys.exit(main())
