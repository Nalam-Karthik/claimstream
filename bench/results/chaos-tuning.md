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
