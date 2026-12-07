#!/usr/bin/env bash
set -euo pipefail

MODE="${1:-delay}"
TARGET_CONTAINER="${2:-shard-2}"
DURATION="${3:-25}"

if [ "$MODE" = "pause" ]; then
  echo "[FAULT] Pausing $TARGET_CONTAINER for ${DURATION}s..."
  docker pause "$TARGET_CONTAINER"
  sleep "$DURATION"
  echo "[FAULT] Unpausing $TARGET_CONTAINER..."
  docker unpause "$TARGET_CONTAINER"
elif [ "$MODE" = "delay" ]; then
  IFACE="${4:-eth0}"
  echo "[FAULT] Adding 60ms +-15ms delay on $TARGET_CONTAINER ($IFACE) for ${DURATION}s..."
  docker exec "$TARGET_CONTAINER" tc qdisc add dev "$IFACE" root netem delay 60ms 15ms distribution normal
  sleep "$DURATION"
  echo "[FAULT] Removing netem delay on $TARGET_CONTAINER..."
  docker exec "$TARGET_CONTAINER" tc qdisc del dev "$IFACE" root
else
  echo "Usage: $0 [pause|delay] <container_name> <duration_sec> [iface]"
  exit 1
fi
