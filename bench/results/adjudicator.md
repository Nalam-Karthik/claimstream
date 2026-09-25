20,000 claims per run; each claim is a full adjudication (member + plan lookup, duplicate check, locked accumulator update, insert) in Postgres. Time includes process start and the consumer group join, so small runs understate the steady-state rate.

| batch_max_messages | worker processes | claims/s |
|---:|---:|---:|
| 1 | 1 | 65 |
| 10 | 1 | 364 |
| 100 | 1 | 619 |
| 500 | 1 | 676 |
| 500 | 3 | 1,030 |
| 500 | 6 | 1,115 |