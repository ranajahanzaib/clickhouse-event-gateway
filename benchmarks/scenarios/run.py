"""Run a bounded concurrent HTTP workload. Tokens are supplied through GATEWAY_TOKENS."""
import argparse
import concurrent.futures
import datetime
import json
import os
import random
import subprocess
import threading
import urllib.parse
import time
import urllib.error
import urllib.request

parser = argparse.ArgumentParser()
parser.add_argument("scenario")
parser.add_argument("--url", default="http://127.0.0.1:8080")
parser.add_argument("--events", type=int, default=1000000)
parser.add_argument("--out", required=True)
args = parser.parse_args()
with open(args.scenario) as f:
    config = json.load(f)
tokens = json.loads(os.environ["GATEWAY_TOKENS"])
if not tokens or args.events < 1:
    raise ValueError("tokens and positive event count required")
batch = config.get("batch", 500)
workers = config.get("workers", 1)
rng = random.Random(config.get("seed", 42))
stop = threading.Event()
samples = []
read_latencies = []

def process_stats(pid):
    if not pid:
        return {}
    try:
        data = subprocess.check_output(["ps", "-p", str(int(pid)), "-o", "%cpu=,rss="], text=True).split()
        return {"cpu_percent": float(data[0]), "rss_bytes": int(data[1]) * 1024} if len(data) >= 2 else {}
    except (OSError, ValueError, subprocess.CalledProcessError):
        return {}

def sample():
    while not stop.is_set():
        entry = {"elapsed_seconds": time.monotonic() - start}
        try:
            with urllib.request.urlopen(args.url + "/metrics", timeout=2) as response:
                metrics = dict(line.split() for line in response.read().decode().splitlines()
                               if line.startswith("gateway_") and len(line.split()) == 2)
                entry["gateway"] = {k: float(v) for k,v in metrics.items()}
        except (OSError, ValueError):
            pass
        entry["gateway_process"] = process_stats(os.getenv("GATEWAY_PID"))
        entry["clickhouse_process"] = process_stats(os.getenv("CLICKHOUSE_PID"))
        samples.append(entry)
        stop.wait(1)

def read_workload():
    mode = config.get("read_mode")
    token = os.getenv("GATEWAY_READ_TOKEN")
    if not mode or not token:
        return
    while not stop.is_set():
        now = datetime.datetime.now(datetime.timezone.utc)
        end = now.replace(minute=0, second=0, microsecond=0)
        if mode == "raw":
            end -= datetime.timedelta(milliseconds=1)
        body = json.dumps({"stream":"benchmark", "from":(end-datetime.timedelta(hours=1)).isoformat(),
                           "to":end.isoformat(), "interval":"1h", "metrics":[{"function":"count"}]}).encode()
        req = urllib.request.Request(args.url+"/v1/aggregate", body, {"Authorization":"Bearer "+token,
                                     "Content-Type":"application/json"})
        t = time.monotonic()
        try:
            with urllib.request.urlopen(req, timeout=10) as response:
                response.read()
        except OSError:
            pass
        read_latencies.append((time.monotonic()-t)*1000)
        stop.wait(.1)

def send(index, tenant, timestamp):
    rows = [{"event_id": f"scenario_{index}_{i}", "stream": "benchmark",
             "event_type": "click", "schema_version": 1, "timestamp": timestamp,
             "properties": {"value": (index * batch + i) % 100,
                            **({"padding": "x" * config["padding_bytes"]} if config.get("padding_bytes") else {}),
                            **({"key": str(index * batch + i)} if config.get("high_cardinality") else {})}}
            for i in range(min(batch, args.events - index * batch))]
    req = urllib.request.Request(args.url + "/v1/events/batch", json.dumps(rows).encode(),
        {"Authorization": "Bearer " + tokens[tenant], "Content-Type": "application/json"})
    start = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=60) as response:
            status = response.status
            response.read()
    except urllib.error.HTTPError as error:
        status = error.code
    except OSError:
        status = 0
    return len(rows), status, (time.monotonic() - start) * 1000

latencies = []
accepted = rejected = 0
start = time.monotonic()
sampler = threading.Thread(target=sample, daemon=True)
reader = threading.Thread(target=read_workload, daemon=True)
sampler.start()
reader.start()
with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
    pending = set()
    for index in range((args.events + batch - 1) // batch):
        rate = config.get("events_per_second", 0)
        if rate:
            stop.wait(max(0, start + index * batch / rate - time.monotonic()))
        if config.get("burst_pause_seconds") and index and index % config.get("burst_batches", 100) == 0:
            stop.wait(config["burst_pause_seconds"])
        tenant = 0 if config.get("skew") and rng.random() < .9 else rng.randrange(len(tokens))
        now = datetime.datetime.now(datetime.timezone.utc)
        if config.get("late") and rng.random() < .1:
            now -= datetime.timedelta(days=1)
        pending.add(pool.submit(send, index, tenant, now.isoformat()))
        if len(pending) >= workers * 2:
            done, pending = concurrent.futures.wait(pending, return_when=concurrent.futures.FIRST_COMPLETED)
            for future in done:
                count, status, latency = future.result()
                accepted += count if status == 200 else 0
                rejected += count if status != 200 else 0
                latencies.append(latency)
    for future in concurrent.futures.as_completed(pending):
        count, status, latency = future.result()
        accepted += count if status == 200 else 0
        rejected += count if status != 200 else 0
        latencies.append(latency)
stop.set()
sampler.join(timeout=3)
reader.join(timeout=12)
seconds = time.monotonic() - start
latencies.sort()
result = {"scenario": config, "events": accepted, "rejected": rejected, "seconds": seconds,
          "events_per_second": accepted / seconds,
          "samples": samples, "read_latency_ms": read_latencies,
          "latency_ms": {str(p): latencies[int((len(latencies)-1)*p)] for p in (.5,.95,.99)}}
with open(args.out, "w") as f:
    json.dump(result, f, indent=2)
