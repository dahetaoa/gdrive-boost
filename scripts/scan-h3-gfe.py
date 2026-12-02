#!/usr/bin/env python3
"""
scan-h3-gfe.py: Standalone scanner for discovering direct-reachable Google Front End (GFE)
IPv4 and IPv6 endpoints supporting HTTP/3 (QUIC / UDP 443) for www.googleapis.com.

Requires curl compiled with HTTP/3 support (`curl --http3-only`).

Usage:
  python3 scripts/scan-h3-gfe.py --v4 -o /etc/gdrive-boost/direct-h3-v4.txt
  python3 scripts/scan-h3-gfe.py --v6 -o /etc/gdrive-boost/direct-h3-v6.txt
"""
import argparse
import concurrent.futures
import os
import subprocess
import sys
import time

# Candidate Google-owned IPv4 /24 prefixes and common GFE host octets
V4_PREFIXES = [
    "142.251.2",
    "172.217.199",
    "172.217.217",
    "172.253.115",
    "172.253.117",
    "172.253.122",
    "74.125.137",
    "74.125.142",
]
V4_OCTETS = [100, 101, 102, 113, 138, 139, 147, 155, 164, 194, 195, 200]

# Candidate Google-owned IPv6 /64 prefixes (2607:f8b0:: US-West GFE) and standard suffixes
V6_PREFIXES = [
    "2607:f8b0:4001:c00",
    "2607:f8b0:4001:c03",
    "2607:f8b0:4001:c0a",
    "2607:f8b0:4002:c00",
    "2607:f8b0:4002:c09",
    "2607:f8b0:4003:c08",
    "2607:f8b0:4004:c04",
    "2607:f8b0:4006:801",
    "2607:f8b0:400d:c01",
    "2607:f8b0:400d:c03",
    "2607:f8b0:400d:c0b",
    "2607:f8b0:400e:c02",
    "2607:f8b0:400e:c05",
    "2607:f8b0:400e:c06",
    "2607:f8b0:400e:c0a",
    "2607:f8b0:400e:c0c",
]
V6_SUFFIXES = ["200a", "200e"]


def probe_h3(ip: str, timeout_s: float = 2.5):
    try:
        p = subprocess.run(
            [
                "curl", "-sS", "--http3-only", "--max-time", str(timeout_s),
                "-I", "-o", "/dev/null",
                "-w", "%{http_code}|%{time_total}",
                "--resolve", f"www.googleapis.com:443:{ip}",
                "https://www.googleapis.com/generate_204",
            ],
            capture_output=True,
            text=True,
            timeout=timeout_s + 1.0,
        )
        if p.returncode != 0 or "|" not in p.stdout:
            return None
        code, tot = p.stdout.strip().split("|", 1)
        if code not in ("200", "204"):
            return None
        return (ip, float(tot) * 1000.0)
    except Exception:
        return None


def main():
    ap = argparse.ArgumentParser(description="Scan direct-reachable Google HTTP/3 GFE endpoints.")
    grp = ap.add_mutually_exclusive_group(required=True)
    grp.add_argument("--v4", action="store_true", help="Scan Google IPv4 HTTP/3 candidates")
    grp.add_argument("--v6", action="store_true", help="Scan Google IPv6 HTTP/3 candidates")
    ap.add_argument("-o", "--output", default="", help="Write verified IP list to file (stdout if omitted)")
    ap.add_argument("-w", "--workers", type=int, default=16, help="Concurrent probe workers")
    ap.add_argument("--max-ms", type=float, default=1200.0, help="Discard endpoints slower than this latency (ms)")
    args = ap.parse_args()

    if args.v4:
        candidates = [f"{p}.{o}" for p in V4_PREFIXES for o in V4_OCTETS]
        label = "h3v4"
    else:
        candidates = [f"{p}::{s}" for p in V6_PREFIXES for s in V6_SUFFIXES]
        label = "h3v6"

    t0 = time.monotonic()
    found = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as ex:
        futs = [ex.submit(probe_h3, ip) for ip in candidates]
        for f in concurrent.futures.as_completed(futs):
            res = f.result()
            if res is not None and res[1] <= args.max_ms:
                found.append(res)

    found.sort(key=lambda x: x[1])
    ts = time.strftime("%Y-%m-%d %H:%M:%S %Z")
    lines = [f"# Scanned by scan-h3-gfe.py ({label}) at {ts} ({len(found)}/{len(candidates)} reachable)"]
    for ip, ms in found:
        lines.append(f"{ip}  # h3_204_ms={ms:.1f}")
    text = "\n".join(lines) + "\n"

    if args.output:
        os.makedirs(os.path.dirname(os.path.abspath(args.output)), exist_ok=True)
        tmp = args.output + ".tmp"
        with open(tmp, "w") as f:
            f.write(text)
        os.replace(tmp, args.output)
        print(f"[scan-h3-gfe:{label}] wrote {len(found)}/{len(candidates)} endpoints to {args.output} in {time.monotonic()-t0:.1f}s")
    else:
        sys.stdout.write(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
