# Medium performance profile

8 clients, 4 KiB values, 16 keys/client, 70% reads; 10-second warmup, 60-second measurement.

Default acceptance requires zero failed requests, successful preparation/warmup,
and at least one successful measured request. Work runs at maximum closed-loop
throughput without pacing.

Example latency budget (opt-in; calibrate for the machine and topology):

```bash
./can-cache-performance-tests/run-local.sh medium --max-p95-ms 75 --max-p99-ms 150
```

These flags are enforced and recorded in JSON. Latency includes failures and
connection setup; pacing waits are excluded. Percentiles are conservative
histogram estimates. CPU, heap and replication lag require separate monitoring.
See [measurement details](../README.md).
