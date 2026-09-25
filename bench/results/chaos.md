300 claims/s for 60 s; broker `kafka-2` killed at t=20 s and restarted at t=40 s.

| metric | value |
|---|---:|
| claims acknowledged (HTTP 202) | 17953 |
| claims adjudicated in Postgres | 17953 |
| **acknowledged but lost** | **0** |
| requests answered 503 (client retries) | 0 |
| POST p99 / max ms over the run | 1982 / 3946 |
