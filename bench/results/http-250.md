Open-model load: 250 POST /v1/claims per second for 60s, plus 5 end-to-end probes per second.

| metric | value |
|---|---:|
| requests completed | 15302 |
| failed requests | 0.000% |
| dropped iterations (k6 couldn't keep up) | 0 |
| POST p50 / p95 / p99 ms | 7.1 / 9.5 / 13.6 |
| end-to-end (HTTP -> Kafka -> Postgres) p50 / p95 / p99 ms | 75.0 / 121.0 / 167.0 |
