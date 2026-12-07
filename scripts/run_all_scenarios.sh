#!/usr/bin/env bash
set -euo pipefail

URL="${1:-http://localhost:8080/api/v1/transfers}"
mkdir -p results

echo "=== Kich ban 1: Ty le xuyen shard (128 luong, SAGA) ==="
for r in 0.0 0.2 0.5 0.8; do
  python3 loadgen/run_benchmark.py \
    --url "$URL" \
    --concurrency 128 \
    --strategy SAGA \
    --cross-shard-ratio "$r" \
    --hot-ratio 0.05 \
    --warmup 30 \
    --duration 120 \
    --out "results/s1_saga_128c_${r}.json"
done

echo "=== Kich ban 2: 2PC vs SAGA (256 luong, 50% xuyen shard, 20% hot accounts) ==="
python3 loadgen/run_benchmark.py \
  --url "$URL" \
  --concurrency 256 \
  --strategy 2PC \
  --cross-shard-ratio 0.50 \
  --hot-ratio 0.20 \
  --hot-accounts "4,8,12,16,20" \
  --warmup 30 \
  --duration 120 \
  --out "results/s2_2pc_256c_hot.json"

python3 loadgen/run_benchmark.py \
  --url "$URL" \
  --concurrency 256 \
  --strategy SAGA \
  --cross-shard-ratio 0.50 \
  --hot-ratio 0.20 \
  --hot-accounts "4,8,12,16,20" \
  --warmup 30 \
  --duration 120 \
  --out "results/s2_saga_256c_hot.json"

echo "=== Kich ban 3: Gia lap pause shard-2 giua luong tai ==="
python3 loadgen/run_benchmark.py \
  --url "$URL" \
  --concurrency 128 \
  --strategy SAGA \
  --cross-shard-ratio 0.50 \
  --hot-ratio 0.05 \
  --warmup 15 \
  --duration 60 \
  --out "results/s3_saga_pause_shard2.json" &
BENCH_PID=$!

sleep 20
bash scripts/fault_inject.sh pause shard-2 20
wait "$BENCH_PID"

echo "Hoan tat chay benchmark. Ket qua luu tai ./results/"
