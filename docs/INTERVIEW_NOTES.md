# Explaining claimstream: likely questions and answers

**Why Kafka and not just a database queue or Redis?**
Kafka is a replicated, partitioned log. Messages aren't deleted when read, so several consumer
groups (adjudication, analytics, notifications) read the same stream independently, and a consumer
can rewind. Partitions give ordering per key and horizontal scaling: 12 partitions allow up to 12
parallel consumers. Replication (RF 3, min ISR 2) gives durability. Redis Streams or a Postgres
`SKIP LOCKED` queue are fine at small scale, but they don't give you replay plus partitioned
ordering plus multi-consumer fan-out together.

**What does `acks=all` actually wait for?**
The partition leader writes the batch and waits until every replica in the in-sync replica set
has it. With `min.insync.replicas=2`, if fewer than 2 replicas are in sync the write is *rejected*
rather than accepted with weak durability. So one broker can die without losing acknowledged data
or stopping writes; two dead brokers stop writes, which is the safe failure.

**What's an idempotent producer?**
The producer gets a producer id; each batch carries a per-partition sequence number. If an ack is
lost and the producer resends, the broker sees a sequence it already has and drops the duplicate.
It prevents duplicates from *producer retries*, not from the application sending twice, which is
why claim ids are deterministic too.

**Why not Kafka transactions / exactly-once semantics (EOS)?**
Kafka EOS covers read-from-Kafka → write-to-Kafka. Our main effect is a write to Postgres, which
can't join a Kafka transaction. The standard answer is at-least-once delivery + an idempotent
consumer keyed on a business id, with offsets committed after the DB commit. That's what
claimstream does, and the crash tests check it at both fault points.

**What happens if the worker dies after the DB commit but before the offset commit?**
The group gives its partitions to another member after the session timeout (10 s here). That
member re-reads from the last committed offset, finds the claims by primary key, changes nothing,
and re-publishes the stored decisions. `claims.adjudicated` may see a decision twice; it's keyed by
claim id, so downstream consumers dedupe.

**Why key by member_id and not claim_id?**
The deductible and out-of-pocket accumulators are per member, per year. With the member as the key,
one consumer handles all of a member's claims, in order. Keying by claim id would spread one
member's claims across consumers that race on the same accumulator row.

**Why retry topics instead of retrying in place?**
Retrying in place blocks the partition: one claim whose eligibility check is down would hold up
every claim behind it. Moving it to `retry.5s` lets the partition continue. The cost is that a
retried claim loses its order relative to the member's other claims; the row lock on the
accumulator keeps the totals right, and only the attribution between two claims can change.

**How do the retry delays work without busy-waiting?**
Retry topics are written in time order. The retry consumer looks at the newest message in its
batch and sleeps until it is `delay` old; by then every older message in the batch is too.

**What does KIP-848 change?**
The classic protocol rebalances "stop the world": every member gives up its partitions and the
group leader re-assigns them. KIP-848 (Kafka 4.0 default) has the broker compute the assignment
and hand out changes incrementally, so a joining or leaving member only moves the partitions that
need to move. The benchmark still showed duplicate reads during joins, because partitions move
before the previous owner committed what it had prefetched.

**Why does the API wait for the ack instead of returning immediately?**
Returning 202 before the ack means a claim can be "accepted" and then lost if the process dies.
Waiting costs ~7 ms at p50. If the ack doesn't arrive in 10 s the API returns 503 and the client
retries, which is safe because of the deterministic claim id. The chaos test caught exactly this:
370 requests got 503 but had in fact been stored.

**What did k6 measure, and why xk6-kafka?**
k6 load-tests HTTP out of the box (`bench/http/ingest.js`: constant arrival rate, so slowdowns
show up as latency instead of quietly lowering the request rate). xk6-kafka is a k6 extension (k6
compiled with a Kafka client) that lets the same tool produce and consume directly against the
brokers, which isolates Kafka's own performance from the API's.

**Why did linger.ms=20 make throughput worse?**
In a closed loop each VU waits for its batch before sending the next, so linger only adds
waiting. Linger pays off when many independent sends arrive within the window, as in the API under
load.

**What does Alembic do here?**
Versioned schema migrations. Each file in `migrations/versions` has an `upgrade()` and
`downgrade()`, chained by `down_revision`, and the `alembic_version` table records where the DB is.
`alembic check` compares the SQLAlchemy models to the migrated schema and fails on drift. The index
migration runs `CREATE INDEX CONCURRENTLY` in `autocommit_block()`, because a plain index build
blocks inserts and CONCURRENTLY can't run inside a transaction. (The companion project shiftless
goes deep on this.)

**How would you run this in production?**
Managed Kafka (MSK or Confluent Cloud) with RF 3 across availability zones; workers as a
Kubernetes Deployment autoscaled on consumer lag (KEDA); a schema registry (Avro/Protobuf) instead
of loose JSON; alerts on lag, DLQ growth and end-to-end p99; idempotency keys on the HTTP API as
well.
