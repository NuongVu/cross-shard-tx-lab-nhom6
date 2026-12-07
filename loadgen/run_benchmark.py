import argparse
import concurrent.futures
import json
import math
import random
import time
import uuid
import urllib.request

def percentile(data, p):
    if not data:
        return 0.0
    s = sorted(data)
    k = (len(s) - 1) * p
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return s[int(k)]
    return s[f] + (k - f) * (s[c] - s[f])

def pick_account(shard_idx, hot_accounts, hot_ratio, num_shards=4):
    if hot_accounts and random.random() < hot_ratio:
        acc = random.choice(hot_accounts)
        return acc, acc % num_shards
    seq = random.randint(1, 50000)
    return seq * num_shards + shard_idx, shard_idx

def send_transfer(url, strategy, cross_shard_ratio, hot_accounts, hot_ratio):
    src_shard = random.randint(0, 3)
    from_acc, _ = pick_account(src_shard, hot_accounts, hot_ratio)
    if random.random() < cross_shard_ratio:
        dst_shard = (src_shard + random.randint(1, 3)) % 4
    else:
        dst_shard = src_shard
    to_acc, _ = pick_account(dst_shard, hot_accounts, hot_ratio)
    if from_acc == to_acc:
        to_acc = ((to_acc + 4) % 200000) or 1

    payload = json.dumps({
        "transfer_id": str(uuid.uuid4()),
        "idempotency_key": f"idem-{uuid.uuid4()}",
        "from_account_id": from_acc,
        "to_account_id": to_acc,
        "amount": 1000.00,
        "strategy": strategy
    }).encode("utf-8")

    req = urllib.request.Request(
        url, data=payload,
        headers={"Content-Type": "application/json"},
        method="POST"
    )
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            resp.read()
            ok = 200 <= resp.status < 300
    except Exception:
        ok = False
    lat_ms = (time.perf_counter() - t0) * 1000.0
    return ok, lat_ms

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="http://localhost:8080/api/v1/transfers")
    ap.add_argument("--concurrency", type=int, default=128)
    ap.add_argument("--strategy", default="SAGA", choices=["2PC", "SAGA"])
    ap.add_argument("--cross-shard-ratio", type=float, default=0.5)
    ap.add_argument("--hot-ratio", type=float, default=0.05)
    ap.add_argument("--hot-accounts", default="4,8,12,16,20")
    ap.add_argument("--warmup", type=int, default=15)
    ap.add_argument("--duration", type=int, default=60)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()

    hot_accs = [int(x) for x in args.hot_accounts.split(",") if x.strip()]
    latencies = []
    success = 0
    failed = 0
    measuring = False
    start_measure = 0.0

    def worker(stop_time):
        nonlocal success, failed
        while time.time() < stop_time:
            ok, lat = send_transfer(
                args.url, args.strategy,
                args.cross_shard_ratio, hot_accs, args.hot_ratio
            )
            if measuring:
                latencies.append(lat)
                if ok:
                    success += 1
                else:
                    failed += 1

    end_time = time.time() + args.warmup + args.duration
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        futures = [pool.submit(worker, end_time) for _ in range(args.concurrency)]
        time.sleep(args.warmup)
        measuring = True
        start_measure = time.perf_counter()
        time.sleep(args.duration)
        measuring = False
        elapsed = time.perf_counter() - start_measure
        for f in futures:
            f.result()

    total = success + failed
    report = {
        "strategy": args.strategy,
        "concurrency": args.concurrency,
        "cross_shard_ratio": args.cross_shard_ratio,
        "hot_ratio": args.hot_ratio,
        "duration_sec": round(elapsed, 2),
        "total_requests": total,
        "success": success,
        "failed": failed,
        "tps": round(total / elapsed, 2) if elapsed > 0 else 0,
        "p50_ms": round(percentile(latencies, 0.50), 2),
        "p95_ms": round(percentile(latencies, 0.95), 2),
        "p99_ms": round(percentile(latencies, 0.99), 2),
    }
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    print(json.dumps(report, indent=2))

if __name__ == "__main__":
    main()
