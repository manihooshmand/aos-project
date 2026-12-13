#!/usr/bin/env python3
"""Collect per-container CPU/RAM samples during a benchmark run, into a CSV.
Env:
  INTERVAL    seconds between samples (default 5)
  OUTFILE     CSV path (default /out/stats.csv)
  SCENARIO    tag
  SERVICES    comma list of service prefixes to track (e.g. redis,mongo,post,nginx,echo)
  REDIS_HOSTS comma list of redis hosts for INFO stats (optional)
  MONGO_HOSTS comma list of mongo hosts for serverStatus (optional)
  DURATION    auto-stop after N seconds (default 60)

Uses the Docker socket at /var/run/docker.sock to call `docker stats --no-stream`.
Also pings redis INFO and mongo serverStatus when host lists are given.
Writes rows: window_id, scenario, service, container, metric, value
"""
import os, sys, csv, time, subprocess, json, threading, shlex

INTERVAL  = int(os.environ.get("INTERVAL", "5"))
OUTFILE   = os.environ.get("OUTFILE", "/out/stats.csv")
SCENARIO  = os.environ.get("SCENARIO", "x")
SERVICES  = [s.strip() for s in os.environ.get("SERVICES", "").split(",") if s.strip()]
REDIS_HS  = [h.strip() for h in os.environ.get("REDIS_HOSTS", "").split(",") if h.strip()]
MONGO_HS  = [h.strip() for h in os.environ.get("MONGO_HOSTS", "").split(",") if h.strip()]
DURATION  = int(os.environ.get("DURATION", "60"))

def shell(cmd):
    try:
        r = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=INTERVAL)
        return r.stdout
    except Exception as e:
        return ""

def parse_docker_stats():
    """docker stats --no-stream --format '{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.NetIO}}'"""
    out = shell("docker stats --no-stream --no-trunc --format "
                "'{{.Name}}\\t{{.CPUPerc}}\\t{{.MemUsage}}'")
    rows = []
    for line in out.strip().splitlines():
        parts = line.split("\t")
        if len(parts) < 3: continue
        name, cpu, mem = parts[0], parts[1], parts[2]
        if not any(name.startswith(p) for p in SERVICES): continue
        # cpu like "1.23%"
        try: cpuf = float(cpu.strip().rstrip("%"))
        except: cpuf = 0.0
        # mem like "12.34MiB / 1GiB"
        memstr = mem.split("/")[0].strip()
        def to_mib(s):
            s = s.strip()
            try:
                if "GiB" in s: return float(s.replace("GiB","").strip())*1024
                if "MiB" in s: return float(s.replace("MiB","").strip())
                if "KiB" in s: return float(s.replace("KiB","").strip())/1024
                if "B" in s:   return float(s.replace("B","").strip())/(1024*1024)
            except: return 0.0
            return 0.0
        rows.append((name, cpuf, to_mib(memstr)))
    return rows

def _service_to_container_map():
    """Map compose service name -> actual container name, using compose labels.
    Container names are like 'optimization-redis1-1', not 'redis1'."""
    m = {}
    out = shell('docker ps --format "{{.Names}}\\t{{.Label \\"com.docker.compose.service\\"}}"')
    for line in out.strip().splitlines():
        parts = line.split("\t")
        if len(parts) == 2:
            m[parts[1]] = parts[0]
    return m

def redis_info():
    """returns list of (host, keyspace_hits, keyspace_misses, evicted, used_memory_mb)"""
    cmap = _service_to_container_map()
    out = []
    for h in REDIS_HS:
        cname = cmap.get(h, h)
        r = shell(f"docker exec {cname} redis-cli INFO stats memory 2>/dev/null")
        hits=miss=ev=mem=0
        for line in r.splitlines():
            if line.startswith("keyspace_hits:"):    hits=int(line.split(":")[1])
            elif line.startswith("keyspace_misses:"): miss=int(line.split(":")[1])
            elif line.startswith("evicted_keys:"):    ev=int(line.split(":")[1])
            elif line.startswith("used_memory:"):     mem=int(line.split(":")[1])/(1024*1024)
        out.append((h, hits, miss, ev, mem))
    return out

def mongo_status():
    cmap = _service_to_container_map()
    out = []
    for h in MONGO_HS:
        cname = cmap.get(h, h)
        r = shell(f"docker exec {cname} mongosh --quiet --eval "
                  f"'JSON.stringify(db.serverStatus().wiredTiger.cache)' 2>/dev/null")
        try:
            c = json.loads(r)
            out.append((h, c.get("bytes currently in the cache", 0)/(1024*1024),
                        c.get("pages requested from the cache", 0)))
        except Exception:
            out.append((h, 0, 0))
    return out

def main():
    os.makedirs(os.path.dirname(OUTFILE), exist_ok=True)
    f = open(OUTFILE, "w", newline="")
    w = csv.writer(f)
    w.writerow(["window_id","scenario","service","container","metric","value"])
    win = 0
    t0 = time.time()
    print(f"[collect] start scenario={SCENARIO} interval={INTERVAL}s duration={DURATION}s", flush=True)
    while time.time() - t0 < DURATION:
        ds = parse_docker_stats()
        for name, cpuf, memmib in ds:
            # name like optimization-redis1-1 -> short service tag
            short = name
            for p in SERVICES:
                if p in name: short = p; break
            w.writerow([win, SCENARIO, short, name, "cpu_percent", f"{cpuf:.3f}"])
            w.writerow([win, SCENARIO, short, name, "mem_mib", f"{memmib:.3f}"])
        for h, hits, miss, ev, mem in redis_info():
            w.writerow([win, SCENARIO, "redis", h, "keyspace_hits", hits])
            w.writerow([win, SCENARIO, "redis", h, "keyspace_misses", miss])
            w.writerow([win, SCENARIO, "redis", h, "evicted_keys", ev])
            w.writerow([win, SCENARIO, "redis", h, "used_memory_mib", f"{mem:.3f}"])
        for h, cache_mib, faults in mongo_status():
            w.writerow([win, SCENARIO, "mongo", h, "cache_mib", f"{cache_mib:.3f}"])
            w.writerow([win, SCENARIO, "mongo", h, "pages_requested", faults])
        f.flush()
        win += 1
        time.sleep(INTERVAL)
    f.close()
    print(f"[collect] done scenario={SCENARIO} windows={win}", flush=True)

if __name__ == "__main__":
    main()
