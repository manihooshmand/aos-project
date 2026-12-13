#!/usr/bin/env python3
"""Self-contained HTTP load generator. Runs inside a container.
Env vars:
  URL         target URL, e.g. http://post:8080/get?id=%d  (the %d is filled per req)
  DURATION    seconds (default 45)
  CONCURRENCY threads (default 128)
  SCENARIO    tag written into the CSV
  OUTFILE     output CSV path (default /out/result.csv)
  WORKINGSET  max id value (default 50000) — ids cycle 1..WORKINGSET
Writes a single CSV row with percentile latencies + throughput.
"""
import os, sys, time, csv, threading, statistics, requests
from concurrent.futures import ThreadPoolExecutor

URL        = os.environ.get("URL", "http://post:8080/get?id=%d")
DURATION   = int(os.environ.get("DURATION", "45"))
CONCURRENCY= int(os.environ.get("CONCURRENCY", "128"))
SCENARIO   = os.environ.get("SCENARIO", "x")
OUTFILE    = os.environ.get("OUTFILE", "/out/result.csv")
WS         = int(os.environ.get("WORKINGSET", "50000"))

# warmup: a few requests to prime redis before timing
def warmup():
    s = requests.Session()
    for i in range(1, 200):
        try: s.get(URL % (i % WS + 1), timeout=5)
        except Exception: pass

def pct(sorted_list, p):
    n = len(sorted_list)
    if n == 0: return 0.0
    k = max(0, min(n-1, int(round(p * (n-1)))))
    return sorted_list[k]

def main():
    print(f"[loadgen] warmup...", flush=True)
    warmup()
    print(f"[loadgen] running {DURATION}s concurrency={CONCURRENCY} scenario={SCENARIO}", flush=True)

    lat = []
    errs = 0
    stop = threading.Event()
    lock = threading.Lock()

    def worker(tid):
        nonlocal errs
        s = requests.Session()
        adapter = requests.adapters.HTTPAdapter(pool_connections=4, pool_maxsize=8)
        s.mount("http://", adapter)
        i = 0
        while not stop.is_set():
            i += 1
            oid = ((tid * 7919 + i) % WS) + 1  # spread across keyspace deterministically
            try:
                t0 = time.perf_counter()
                r = s.get(URL % oid, timeout=5)
                dt = (time.perf_counter() - t0) * 1000.0
                with lock:
                    lat.append(dt)
                    if r.status_code != 200:
                        errs += 1
            except Exception:
                with lock:
                    errs += 1

    t_start = time.time()
    with ThreadPoolExecutor(max_workers=CONCURRENCY) as ex:
        for t in range(CONCURRENCY):
            ex.submit(worker, t)
        time.sleep(DURATION)
        stop.set()
    wall = time.time() - t_start

    lat.sort()
    n = len(lat)
    p50 = pct(lat, 0.50); p95 = pct(lat, 0.95); p99 = pct(lat, 0.99)
    mean = statistics.mean(lat) if lat else 0.0
    mx = max(lat) if lat else 0.0
    rps = n / wall if wall > 0 else 0.0

    os.makedirs(os.path.dirname(OUTFILE), exist_ok=True)
    with open(OUTFILE, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["scenario","requests","errors","p50_ms","p95_ms","p99_ms",
                    "mean_ms","max_ms","throughput_rps","duration_s"])
        w.writerow([SCENARIO, n, errs,
                    f"{p50:.3f}", f"{p95:.3f}", f"{p99:.3f}",
                    f"{mean:.3f}", f"{mx:.3f}", f"{rps:.1f}", f"{wall:.1f}"])
    print(f"[loadgen] done scenario={SCENARIO} n={n} errs={errs} "
          f"p50={p50:.2f} p95={p95:.2f} p99={p99:.2f} rps={rps:.0f}", flush=True)

if __name__ == "__main__":
    main()
