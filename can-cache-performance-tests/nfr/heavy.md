# Heavy: 5 GB in 5 minutes

16 clients, 256 KiB values, 4 keys/client, 50% reads; 5-second warmup, 300-second
measured window. The live key pool is 16 MiB before cache/replication overhead.

```bash
./can-cache-performance-tests/run-local.sh heavy
```

Acceptance requires zero failed requests, successful preparation/warmup, and at
least 5,000,000,000 SET payload bytes acknowledged before the window closes.
Preparation, warmup, GET, protocol and replication bytes are excluded. SETs are
scheduled across the first 98% of the window. Full-sized SET rounding may exceed
the target by up to 262,143 bytes. This needs about 17 MB/s during the send
schedule, plus GET and replication traffic. It is a target, not measured capacity.

```bash
./can-cache-performance-tests/run-local.sh heavy --warmup 1 --duration 10 --target-gb 0.05
```

This short check targets 50 MB / 10 s; it does not establish 5 GB / 300 s capacity.
Failed targets return nonzero and keep actual bytes in JSON. See the [README](../README.md).
