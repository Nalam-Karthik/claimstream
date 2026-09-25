Open-model load: 500 POST /v1/claims per second for 60s, plus 5 end-to-end probes per second.

| metric | value |
|---|---:|
| requests completed | 30302 |
| failed requests | 0.000% |
| dropped iterations (k6 couldn't keep up) | 0 |
| POST p50 / p95 / p99 ms | 7.0 / 12.0 / 18.7 |
| end-to-end (HTTP -> Kafka -> Postgres) p50 / p95 / p99 ms | 94.0 / 355.0 / 483.0 |
