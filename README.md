# claimstream

Real-time health-insurance claims adjudication on Apache Kafka. A provider submits a claim over
HTTP; the claim is acknowledged once three brokers have it; adjudicators apply the member's plan
(eligibility, coverage, prior authorisation, deductible, coinsurance, out-of-pocket maximum) and
record the decision in Postgres **exactly once**, even when workers crash mid-batch, brokers die, or
the same claim arrives three times.

The repo also contains a **k6 + xk6-kafka benchmark suite** that measures Kafka itself (acks,
batching, compression, message size, consumer-group scaling), the adjudicator, the full HTTP path,
and a broker-kill chaos test. Results: [bench/RESULTS.md](bench/RESULTS.md).

```
 provider ──POST /v1/claims──▶ FastAPI ──produce(key=member_id, acks=all, idempotent)──▶ claims.submitted (12 partitions, RF 3)
            ◀── 202 + claim_id ──┘ (only after the brokers ack)                               │
                                                                    consumer group "adjudicator" (N processes)
                                                                                              │  batch of ≤500
                                                              ┌───────── one Postgres transaction ─────────┐
                                                              │ per claim: SAVEPOINT → rules → accumulator │
                                                              └────────────────────────────────────────────┘
                                                                     │ ok             │ transient error   │ malformed
                                                                     ▼                ▼                   ▼
                                                          claims.adjudicated   claims.retry.5s ─▶ claims.retry.30s ─▶ claims.dlq
                                                                                                                    │
                                                                         dead_letters table ◀── DLQ worker ◀────────┘
                                                                         GET /v1/dlq, POST /v1/dlq/{id}/replay
```

## Guarantees and how each one holds

| Guarantee | Mechanism |
|---|---|
| **An acknowledged claim is never lost** | The API answers 202 only after the produce is acked with `acks=all`, and topics use `min.insync.replicas=2`: the event is on at least 2 of 3 brokers before the provider hears "accepted". Tested by killing a broker under load: 0 acknowledged claims lost ([chaos results](bench/RESULTS.md#broker-failure-under-load)). |
| **No duplicate writes from producer retries** | `enable.idempotence=true`: the broker tracks a producer id + per-partition sequence number and drops a retried batch it already has. |
| **A resubmitted claim is the same claim** | `claim_id = uuid5(provider_id, external_claim_id)`. A provider retrying after a timeout produces the same id, so the consumer recognises it. |
| **Each claim is applied exactly once** | At-least-once delivery + an idempotent consumer. Offsets are committed only **after** the DB transaction commits and the outputs are acked; a crash anywhere before that redelivers the batch, and the claim's primary key turns the redelivery into "re-emit the stored decision". Tested by `os._exit(137)` at two fault points with real subprocesses (`tests/test_crash_recovery.py`). |
| **A member's deductible is computed in order** | Messages are keyed by `member_id`, so all of a member's claims land on one partition, and a partition is consumed by one group member at a time. The accumulator row is still locked (`ON CONFLICT DO UPDATE … RETURNING` takes the lock), because the retry stage can process the same member concurrently. |
| **A flaky dependency doesn't block the partition** | Transient failures go to `claims.retry.5s`, then `claims.retry.30s`, then the DLQ (*non-blocking retries*). The main partition keeps moving; retry consumers hold each batch until its delay has passed. |
| **Poison messages don't crash-loop** | Messages that fail validation go straight to the DLQ (retrying can't fix them). The DLQ is persisted to Postgres, can be inspected over the API, and replayed once the bug is fixed; replay is idempotent. |
| **One bad claim doesn't fail its batch** | One transaction per batch for throughput, with a `SAVEPOINT` per claim, so a failing claim rolls back alone. |
| **Schema changes are versioned and checked** | Alembic migrations (`migrations/versions`). CI-style checks: `alembic check` fails if the ORM models drift from the migrations, and a test runs upgrade → downgrade → upgrade. The index migration uses `CREATE INDEX CONCURRENTLY` in an autocommit block so it doesn't block inserts on a live table. |

## How a claim flows, step by step

1. **Intake** (`claimstream/api.py`). Pydantic validates the body (procedure code format, positive
   amount, ...) and builds a `ClaimSubmitted` event with the deterministic `claim_id`.
   `AsyncProducer.send()` hands it to librdkafka and awaits the delivery report. librdkafka batches
   in the background (`linger.ms=5`, lz4); a poller thread resolves an asyncio future per message
   when the brokers ack. (I didn't use `confluent_kafka.aio.AIOProducer`: it adds a second app-side
   buffer with a 1 s flush timer, which at low traffic puts up to a second on every request.)
2. **Partitioning.** The key is `member_id`; Kafka hashes it (murmur2) to pick a partition. Same
   member → same partition → ordered.
3. **Consume** (`claimstream/worker.py`). Each worker process is a member of the `adjudicator`
   consumer group, using the **KIP-848** rebalance protocol (`group.protocol=consumer`, default on
   Kafka 4.0): the broker assigns partitions incrementally, so adding a worker doesn't stop the
   group. A worker takes up to 500 messages per `consume()` call.
4. **Adjudicate** (`claimstream/processor.py`, `claimstream/rules.py`). One transaction for the
   batch. Members and already-decided claims for the whole batch are loaded in two queries. Per
   claim, inside a savepoint: already decided? → re-emit. Unknown member → deny. Eligibility
   service (simulated, can fail transiently) → raise `TransientError`. Same service billed under
   another claim number → deny as duplicate. Otherwise lock the member's accumulator and run the
   **pure** `adjudicate()` function: allowed = min(billed, fee schedule); the member pays the
   deductible first, then coinsurance, capped at the out-of-pocket maximum; the plan pays the rest.
   All money is integer cents, rounded half-up in integers.
5. **Publish, then commit.** After the DB commit: decisions → `claims.adjudicated` (keyed by claim
   id), failures → the next retry topic or the DLQ, then `flush()` until everything is acked, and
   only then `commit()` the consumer offsets. If any delivery failed, the offsets are not committed
   and the batch is redelivered.
6. **Read** `GET /v1/claims/{id}` returns the decision from Postgres (404 until it's decided).

## Benchmarks: what was measured and what it showed

All on one laptop (Apple M4), with 3 brokers + Postgres + the load generator in Docker, so
absolute numbers are bounded by the machine; the comparisons are the point. Full tables:
[bench/RESULTS.md](bench/RESULTS.md).

**Kafka with k6 + [xk6-kafka](https://github.com/mostafa/xk6-kafka)** (`bench/kafka/*.js`,
`bench/run_kafka_matrix.sh`), changing one producer setting at a time:

- **Durability costs throughput:** `acks=0` → 111k msgs/s, `acks=1` → 59k, `acks=all` → 44k
  (512 B messages, RF 3). `acks=all` waits for the in-sync replicas; that's the price of the
  no-loss guarantee above.
- **Batching dominates:** 10 messages per call → 8.5k msgs/s, 100 → 44k, 1000 → 109k. Fixed
  per-request overhead gets amortised; latency per call goes up (p99 17 → 150 ms).
- **`linger.ms=20` was *slower* than 5.** Each k6 VU waits for its batch before sending the next
  (a closed loop), so linger only adds waiting. Linger helps when many independent sends can be
  coalesced (as in the API under load), not when the caller already batches.
- **Compression didn't help here:** on loopback there's no network to save, so lz4/zstd are pure
  CPU. On a real network with larger, less repetitive payloads the trade flips.
- **Consumers beyond 3 got slower, and at 12+ nearly every message was read twice.** librdkafka
  prefetches up to 64 MB per consumer; as members join, partitions move to new owners, which
  re-read from the last committed offset. That's at-least-once delivery in action, and the reason
  the adjudicator commits manually and dedupes by `claim_id`.

**Adjudicator** (`bench/adjudicator_throughput.py`): one DB transaction per message → 65 claims/s;
batches of 500 → 676/s per process (10×); 6 processes → 1,115/s. Loading a batch's members and
existing claims in two queries instead of two per claim raised the single-process rate from 496
to 676/s (+36%).

**End to end with k6** (`bench/http/ingest.js`, open-model constant arrival rate): at 500
claims/s, POST p99 19 ms and HTTP→Kafka→Postgres p99 483 ms, 0 failures. At 1000/s intake still
acked everything (p99 100 ms) but adjudication fell behind and lag grew. Kafka absorbs the burst
and the consumers catch up afterwards.

**Broker killed under load** (`bench/chaos_broker_kill.sh`): 0 acknowledged claims lost. Tuning
cut the failover stall from 10 s to 2 s (p99): the producer's `request.timeout.ms` (30 s → 3 s)
on the client side, and `broker.session.timeout.ms` (9 s → 2 s) on the controller side, which
decides how quickly a dead broker's partitions get new leaders.

## Running it

```bash
make install            # uv venv + deps
make up                 # 3 Kafka brokers (KRaft) + Postgres
make seed               # alembic upgrade head + 3 plans, 10,000 members
make api                # :8090
make worker             # adjudicator (run several for more partitions in parallel)
make retry dlq          # retry tiers and the DLQ sink
make monitoring         # Prometheus :9095, Grafana :3005 (dashboard "claimstream": lag, rates, latency)

curl -X POST localhost:8090/v1/claims -H 'content-type: application/json' -d \
  '{"member_id":"M000001","provider_id":"P1","external_claim_id":"E1","procedure_code":"99213","billed_cents":15000,"service_date":"2026-03-10"}'

make test               # 35 tests against the real cluster, ~45 s
make lint               # ruff + alembic check
make bench-kafka        # k6/xk6-kafka matrix (~10 min), writes bench/RESULTS.md
make bench-adjudicator
RATE=500 make bench-http
make chaos              # needs api + workers running
```

## Tests

`make test` runs against the docker compose cluster; each test gets fresh topics and the session
gets its own Alembic-migrated database.

- `test_rules.py`: benefit maths (deductible, coinsurance, OOP cap, rounding, denials, pends)
- `test_processor.py`: redelivery returns the stored decision; duplicates; unknown/lapsed members
- `test_worker.py`: real consumer groups end to end; duplicate messages; retry tier; DLQ for exhausted and malformed messages
- `test_crash_recovery.py`: a worker process killed after the DB commit, and after producing,
  then a fresh worker; asserts every claim applied once and every decision published
- `test_api.py`: 202/Location, idempotent resubmission, validation, DLQ list and replay
- `test_migrations.py`: upgrade/downgrade round trip, `alembic check`, linear history

## Layout

```
claimstream/
  api.py          HTTP intake + reads + DLQ admin
  kafka.py        producer/consumer config, topic setup, asyncio producer bridge
  worker.py       batch loop: consume → transaction → publish → commit; stages and DLQ sink
  processor.py    one claim against Postgres (idempotency, locks, batch cache)
  rules.py        pure adjudication logic
  events.py       event schemas, deterministic claim ids
  models.py       SQLAlchemy models (kept in sync with migrations by `alembic check`)
migrations/       Alembic: initial schema → retries + dead letters → concurrent index
bench/            k6 + xk6-kafka scripts, adjudicator benchmark, chaos test, report generator
ops/              Prometheus scrape config, Grafana datasource + dashboard
```
