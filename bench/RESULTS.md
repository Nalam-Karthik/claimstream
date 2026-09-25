# Benchmark results

Generated 2026-09-25 by `bench/report.py` on one laptop (Apple M4, Darwin 27.2.0), with all three brokers, Postgres and the load generator sharing it in Docker. Absolute numbers are bounded by that machine; the comparisons between rows are the point.

## Producer (k6 + xk6-kafka)

Baseline: `acks=all`, `linger.ms=5`, 100 messages per `produce()` call, no compression, ~512 B claim events, 12 partitions x RF 3 (`min.insync.replicas=2`), 8 VUs. Each table changes one setting from the baseline. Latency is one `produce()` call (a batch of messages) until the broker acks.

### Durability: `acks`

| acks | msgs/s | MB/s | p50 ms | p95 ms | p99 ms | errors |
|---|---:|---:|---:|---:|---:|---:|
| 0 | 111,549 | 60.5 | 4.5 | 17.0 | 27.8 | 0 |
| 1 | 59,274 | 32.1 | 10.5 | 21.2 | 34.5 | 0 |
| all | 43,872 | 23.8 | 14.3 | 26.7 | 42.1 | 0 |

### Batching delay: `linger.ms`

| linger_ms | msgs/s | MB/s | p50 ms | p95 ms | p99 ms | errors |
|---|---:|---:|---:|---:|---:|---:|
| 0 | 41,431 | 22.5 | 14.9 | 30.6 | 44.9 | 0 |
| 5 | 43,872 | 23.8 | 14.3 | 26.7 | 42.1 | 0 |
| 20 | 25,695 | 13.9 | 26.1 | 36.5 | 46.0 | 0 |

### Messages per produce() call

| batch | msgs/s | MB/s | p50 ms | p95 ms | p99 ms | errors |
|---|---:|---:|---:|---:|---:|---:|
| 10 | 8,452 | 4.6 | 7.8 | 12.1 | 17.0 | 0 |
| 100 | 43,872 | 23.8 | 14.3 | 26.7 | 42.1 | 0 |
| 1000 | 109,440 | 59.3 | 61.0 | 102.8 | 150.3 | 0 |

### Compression

| compression | msgs/s | MB/s | p50 ms | p95 ms | p99 ms | errors |
|---|---:|---:|---:|---:|---:|---:|
| none | 43,872 | 23.8 | 14.3 | 26.7 | 42.1 | 0 |
| lz4 | 32,557 | 17.6 | 17.0 | 47.3 | 99.0 | 0 |
| snappy | 45,497 | 24.7 | 14.0 | 25.9 | 40.1 | 0 |
| zstd | 35,019 | 19.0 | 16.7 | 37.3 | 85.1 | 0 |
| gzip | 42,942 | 23.3 | 15.0 | 26.7 | 38.6 | 0 |

### Message size (bytes)

| msg_bytes | msgs/s | MB/s | p50 ms | p95 ms | p99 ms | errors |
|---|---:|---:|---:|---:|---:|---:|
| 128 | 50,815 | 13.9 | 12.8 | 22.6 | 34.4 | 0 |
| 512 | 43,872 | 23.8 | 14.3 | 26.7 | 42.1 | 0 |
| 2048 | 30,205 | 62.8 | 21.6 | 37.3 | 58.5 | 0 |
| 8192 | 13,439 | 110.5 | 46.6 | 88.2 | 175.5 | 0 |

## Consumer group scaling (k6 + xk6-kafka)

One topic, 12 partitions, preloaded with 1,000,000 messages; N consumers in one group drain it. Effective throughput = 1,000,000 / drain time (first poll -> last message). "Redelivered" counts messages read twice because a partition moved between consumers during a rebalance before its offset was committed.

| consumers | drain s | effective msgs/s | redelivered |
|---:|---:|---:|---:|
| 1 | 4.95 | 202,143 | 0 |
| 2 | 3.82 | 261,780 | 0 |
| 3 | 3.09 | 323,834 | 0 |
| 6 | 4.01 | 249,190 | 0 |
| 12 | 4.82 | 207,555 | 975,882 |
| 16 | 4.31 | 231,857 | 1,000,000 |

## Adjudicator: batch size vs throughput

20,000 claims per run; each claim is a full adjudication (member + plan lookup, duplicate check, locked accumulator update, insert) in Postgres. Time includes process start and the consumer group join, so small runs understate the steady-state rate.

| batch_max_messages | worker processes | claims/s |
|---:|---:|---:|
| 1 | 1 | 65 |
| 10 | 1 | 364 |
| 100 | 1 | 619 |
| 500 | 1 | 676 |
| 500 | 3 | 1,030 |
| 500 | 6 | 1,115 |

## End to end over HTTP (k6)

Open-model load: 250 POST /v1/claims per second for 60s, plus 5 end-to-end probes per second.

| metric | value |
|---|---:|
| requests completed | 15302 |
| failed requests | 0.000% |
| dropped iterations (k6 couldn't keep up) | 0 |
| POST p50 / p95 / p99 ms | 7.1 / 9.5 / 13.6 |
| end-to-end (HTTP -> Kafka -> Postgres) p50 / p95 / p99 ms | 75.0 / 121.0 / 167.0 |

Open-model load: 500 POST /v1/claims per second for 60s, plus 5 end-to-end probes per second.

| metric | value |
|---|---:|
| requests completed | 30302 |
| failed requests | 0.000% |
| dropped iterations (k6 couldn't keep up) | 0 |
| POST p50 / p95 / p99 ms | 7.0 / 12.0 / 18.7 |
| end-to-end (HTTP -> Kafka -> Postgres) p50 / p95 / p99 ms | 94.0 / 355.0 / 483.0 |

Open-model load: 1000 POST /v1/claims per second for 60s, plus 5 end-to-end probes per second.

| metric | value |
|---|---:|
| requests completed | 60170 |
| failed requests | 0.000% |
| dropped iterations (k6 couldn't keep up) | 132 |
| POST p50 / p95 / p99 ms | 10.7 / 56.7 / 99.5 |
| end-to-end (HTTP -> Kafka -> Postgres) p50 / p95 / p99 ms | 861.0 / 3121.5 / 3152.0 |

## Broker failure under load

300 claims/s for 60 s; broker `kafka-2` killed at t=20 s and restarted at t=40 s.

| metric | value |
|---|---:|
| claims acknowledged (HTTP 202) | 17953 |
| claims adjudicated in Postgres | 17953 |
| **acknowledged but lost** | **0** |
| requests answered 503 (client retries) | 0 |
| POST p99 / max ms over the run | 1982 / 3946 |

### Failover tuning (same test, three configurations)

| configuration | acked but lost | 503 (ack not received in 10 s) | POST p99 | POST max |
|---|---:|---:|---:|---:|
| defaults (librdkafka `request.timeout.ms` 30 s, broker session 9 s) | 0 | 370 | 10.0 s | 10.0 s |
| + producer `request.timeout.ms=3000`, `socket.connection.setup.timeout.ms=3000` | 0 | 0 | 8.1 s | 9.0 s |
| + broker `broker.session.timeout.ms=2000`, heartbeat 500 ms (current) | 0 | 0 | 2.0 s | 3.9 s |

With the defaults, the 370 requests that got a 503 were in fact stored: Postgres ended with 370 more
claims than were acknowledged. The write reached Kafka, but the ack didn't reach the API within
10 s. A client that retries such a request sends the same `(provider, external_claim_id)` and gets
the same `claim_id`, so the retry dedupes instead of double-billing.

