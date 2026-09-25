#!/usr/bin/env bash
# Sweep producer and consumer settings with k6 + xk6-kafka, then write bench/RESULTS.md.
# Needs the compose cluster running (make up). Takes ~10 minutes.
#   DURATION=20s ./bench/run_kafka_matrix.sh
set -euo pipefail
cd "$(dirname "$0")/.."

IMAGE=mostafamoradian/xk6-kafka:latest
NETWORK=claimstream_default
DURATION=${DURATION:-20s}
TOTAL=${TOTAL:-1000000}
mkdir -p bench/results
rm -f bench/results/*.json

k6() { docker run --rm --network "$NETWORK" -v "$PWD/bench:/bench" "$@" "$IMAGE" run --quiet "${K6_SCRIPT}" >/dev/null; }
topics() { docker exec claimstream-kafka-1-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 "$@"; }

produce() {  # one-factor-at-a-time from the baseline: acks=all, linger 5ms, batch 100, no compression, 512 B
  local acks=$1 linger=$2 batch=$3 comp=$4 bytes=$5
  echo "produce acks=$acks linger=$linger batch=$batch compression=$comp bytes=$bytes"
  K6_SCRIPT=/bench/kafka/produce.js k6 -e ACKS="$acks" -e LINGER_MS="$linger" -e BATCH="$batch" \
    -e COMPRESSION="$comp" -e MSG_BYTES="$bytes" -e DURATION="$DURATION"
}

for acks in 0 1 -1; do produce "$acks" 5 100 none 512; done
for linger in 0 20; do produce -1 "$linger" 100 none 512; done
for batch in 10 1000; do produce -1 5 "$batch" none 512; done
for comp in lz4 zstd snappy gzip; do produce -1 5 100 "$comp" 512; done
for bytes in 128 2048 8192; do produce -1 5 100 none "$bytes"; done

TOPIC=bench.consume.$RANDOM
topics --create --topic "$TOPIC" --partitions 12 --replication-factor 3 >/dev/null
echo "preload $TOTAL messages into $TOPIC"
K6_SCRIPT=/bench/kafka/preload.js k6 -e TOPIC="$TOPIC" -e TOTAL="$TOTAL"
for vus in 1 2 3 6 12 16; do
  echo "consume with $vus consumers"
  K6_SCRIPT=/bench/kafka/consume.js k6 -e TOPIC="$TOPIC" -e TOTAL="$TOTAL" -e VUS="$vus" \
    -e GROUP="bench-$vus-$RANDOM" -e DURATION=25s
done
topics --delete --topic "$TOPIC"

.venv/bin/python bench/report.py
