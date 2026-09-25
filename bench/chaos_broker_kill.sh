#!/usr/bin/env bash
# Kill a Kafka broker in the middle of a k6 load test and check that no acknowledged claim is lost.
#
# Every 202 the API returns means 2 of 3 replicas have the event (acks=all, min.insync.replicas=2),
# so with one broker down writes should continue and every accepted claim should end up adjudicated.
# Needs: make up, the API on :8090 and at least one `submitted` worker running (make demo-stack).
set -euo pipefail
cd "$(dirname "$0")/.."

RATE=${RATE:-300}
VICTIM=${VICTIM:-claimstream-kafka-2-1}
PSQL="docker exec claimstream-postgres-1 psql -U claimstream -tAc"
accepted() { curl -s localhost:8090/metrics/ | awk '/^claimstream_claims_ingested_total\{outcome="accepted"\}/ {print int($2)}'; }

$PSQL "TRUNCATE claims, accumulators" >/dev/null
before=$(accepted); before=${before:-0}

k6 run --quiet -e RATE="$RATE" -e DURATION=60s -e RESULTS_DIR=bench/results/chaos-k6 bench/http/ingest.js >/dev/null 2>&1 &
K6=$!
sleep 20; echo "t=20s  killing $VICTIM"; docker kill "$VICTIM" >/dev/null
sleep 20; echo "t=40s  restarting $VICTIM"; docker start "$VICTIM" >/dev/null
wait $K6 || true   # thresholds may fail during failover; the loss check below is what matters

after=$(accepted); ok=$((after - before))
echo "waiting for the adjudicator to catch up on $ok accepted claims"
for _ in $(seq 1 120); do
  stored=$($PSQL "select count(*) from claims")
  [ "$stored" -ge "$ok" ] && break
  sleep 1
done
stored=$($PSQL "select count(*) from claims")
failed=$(python3 -c "import json;print(json.load(open('bench/results/chaos-k6/http.json'))['metrics']['http_req_failed']['values']['passes'])")
p99=$(python3 -c "import json;m=json.load(open('bench/results/chaos-k6/http.json'))['metrics'];print(round(m['http_req_duration']['values']['p(99)']))")
max=$(python3 -c "import json;m=json.load(open('bench/results/chaos-k6/http.json'))['metrics'];print(round(m['http_req_duration']['values']['max']))")

cat > bench/results/chaos.md <<MD
${RATE} claims/s for 60 s; broker \`kafka-2\` killed at t=20 s and restarted at t=40 s.

| metric | value |
|---|---:|
| claims acknowledged (HTTP 202) | ${ok} |
| claims adjudicated in Postgres | ${stored} |
| **acknowledged but lost** | **$((ok > stored ? ok - stored : 0))** |
| requests answered 503 (client retries) | ${failed} |
| POST p99 / max ms over the run | ${p99} / ${max} |
MD
cat bench/results/chaos.md
