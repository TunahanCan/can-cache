# Xl performance profile

32 clients, 256 KiB values, 4 keys/client, 50% reads; 15-second warmup, 300-second measurement.

Default acceptance requires zero failed requests, successful preparation/warmup,
and at least one successful measured request. Work runs at maximum closed-loop
throughput without pacing.

Example latency budget (opt-in; calibrate for the machine and topology):

```bash
./can-cache-performance-tests/run-local.sh xl --max-p95-ms 160 --max-p99-ms 250
```

These flags are enforced and recorded in JSON. Latency includes failures and
connection setup; pacing waits are excluded. Percentiles are conservative
histogram estimates. CPU, heap and replication lag require separate monitoring.
See [measurement details](../README.md).
