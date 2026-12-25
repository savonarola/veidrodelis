# Benchmarks

Choose the workload closest to your application. For independent lookups, compare [local reads](#local-reads). For sustained writes, compare [concurrent reads and writes](#concurrent-reads-and-writes) and [batched updates](#batched-updates). For a local copy of a primary, see [replication](#replication).

We measured standalone storage at `a9fb80a` with release NIFs on Linux, an AMD Ryzen 7 8745HS, 16 logical CPUs, Erlang/OTP 29 and Elixir 1.20.5. Readers and producers are Elixir processes in the same VM. Rates sum all processes performing that operation. Tables report medians across runs. Read p99 is the time within which 99% of measured reads finished.

## Local reads

The read-only test uses eight readers, 100,000 keys, 16-byte values and 32 fields per hash. The ETS `:set` has `read_concurrency: true`. It stores each hash field under `{key, field}`. The table shows millions of calls/s across three runs. A batch counts as one call.

| Query | ETS | Veidrodelis |
|---|---:|---:|
| `get` | 48.66 | 47.60 |
| `hget` | 42.10 | 33.01 |
| 8 fields (ETS loop vs. `hmget`) | 5.35 | 11.23 |
| 8 keys (ETS loop vs. `read_tx`) | 7.20 | 8.29 |

Single-key `get` throughput was similar. ETS returned individual fields faster. Veidrodelis completed about twice as many eight-field queries per second.

For the eight-key comparison, ETS runs `Enum.map` over the keys and calls `:ets.lookup_element/4` once per key. Veidrodelis passes eight `get` commands to one `read_tx/3` call. Both return a list of results. We count each complete list as one query. The ETS loop provides no transaction across keys: a concurrent writer can change data between lookups. Veidrodelis holds a shared lock across the entire list. The same distinction applies to the eight-field comparison.

## Concurrent reads and writes

The following tests enable `read_concurrency` and `write_concurrency` on ETS. Each engine runs with the same number of producers. ETS producers write directly. Veidrodelis producers use `write_async/3` with the default 1 ms commit interval. Write throughput includes waiting for every producer's final ticket. Compare read and write rates together because producers submit as fast as they can.

### Random keys and hash fields

Each process cycles through 4,096 random locations drawn from the same 100,000 entries. Both engines use identical seeded sequences. All reads hit existing entries. Producers replace 16-byte values. ETS uses a public `:set`. Each trial lasts 500 ms. We ran three trials per configuration and timed one read in 127.

All runs used eight readers. Rates are millions of operations/s. Each pair lists **ETS / Veidrodelis**.

| Operations | Producers | Reads/s (M) | Writes/s (M) | Read p99 (ns) |
|---|---:|---:|---:|---:|
| `get` / `set` | 0 | 46.05 / 58.26 | 0 / 0 | 411 / 361 |
| `get` / `set` | 1 | 39.56 / 33.38 | 2.54 / 1.31 | 470 / 461 |
| `get` / `set` | 4 | 31.30 / 25.17 | 10.49 / 1.27 | 551 / 541 |
| `hget` / `hset` | 0 | 33.23 / 44.29 | 0 / 0 | 551 / 401 |
| `hget` / `hset` | 1 | 29.61 / 23.41 | 1.97 / 1.25 | 611 / 581 |
| `hget` / `hset` | 4 | 23.58 / 17.29 | 8.16 / 1.24 | 741 / 682 |

Veidrodelis led on both lookups without writers in this test. The [local reads](#local-reads) test uses different input sequences, timing and ETS options. Neither test alone predicts which store will serve individual lookups faster in your application.

With writers, ETS sustained more reads and writes. Veidrodelis serializes commits per store. Increasing producers from one to four left its write rate near 1.3 million updates/s. Read p99 was similar, though Veidrodelis recorded more reads over 100 µs.

### Nested tuple matching

Eight readers matched the same prefix in a set of 100,000 nested tuples. Each query returned 100 bindings. ETS used `:ordered_set`. We measured three 400 ms trials per configuration.

Paged scans release the lock between pages. Atomic scans hold it across the whole range. These results fit in one page of 512 entries. The paged call can run on a normal scheduler. The atomic call always uses a dirty CPU scheduler. Longer scans can show a different trade-off.

The producer alternately added and removed a member outside the matching prefix. Each operation counted as one write.

| Producers | Store | Queries/s | Completed writes/s | Read p99 |
|---:|---|---:|---:|---:|
| 0 | ETS | 656,531 | 0 | 21 µs |
| 0 | Veidrodelis, paged | 600,167 | 0 | 18 µs |
| 0 | Veidrodelis, atomic | 450,480 | 0 | 30 µs |
| 1 | ETS | 587,469 | 4,465,498 | 26 µs |
| 1 | Veidrodelis, paged | 431,655 | 1,415,585 | 36 µs |
| 1 | Veidrodelis, atomic | 350,681 | 1,403,935 | 175 µs |

## Batched updates

**Avoid tight loops of synchronous standalone writes.** Under contention, each queued call can wait for the commit timer. Submit independent writes with `write_async/3`. Use `write_tx_async/3` for an atomic group. Await the last ticket to confirm completion and check individual results for errors.

One standalone producer submitted asynchronous transactions with no readers. Each transaction updated the same 64 distinct eight-byte keys. Each rate counts individual updates and includes the wait for the final commit. We ran each workload three times in fresh VMs for 700 ms at the default 1 ms commit interval.

| Commands per transaction | Updates/s |
|---|---:|
| 64 increments | 12.90M |
| 64 sets, 16-byte values | 13.19M |
| 64 sets, 150-byte values | 7.08M |
| 63 sets with 16-byte values, then one with a 256-byte value | 6.07M |

An oversized command makes the whole transaction use the saved Erlang term. When that command comes last, the store discards the work it did to pack the preceding commands. These rates measure local commits. See [replication](#replication) for end-to-end throughput.

### Uncontended write latency

One synchronous producer replaced existing values or incremented one counter with no readers. The table reports nanoseconds per update across five runs with 100,000 keys and 16-byte values. The ETS `:set` used `write_concurrency: true`. Veidrodelis used a 0 ms commit interval. We measured individual operations in the run with batches of eight.

| Operation | ETS | Veidrodelis |
|---|---:|---:|
| `set` | 140 | 160 |
| `incr` | 88 | 154 |
| 8 × `set` | 83 (list) / 142 (loop) | 90 |
| 8 × `incr` | 20 (list) / 87 (loop) | 90 |
| 64 × `set` | 76 (list) / 135 (loop) | 145 |
| 64 × `incr` | 10 (list) / 86 (loop) | 119 |

ETS accepts lists of objects in `:ets.insert/2` and lists of updates to one object in `:ets.update_counter/3`. A loop of individual ETS calls does not make the batch atomic. Veidrodelis `write_tx/3` can mix operations on different keys in one transaction.

## Replication

These earlier measurements used Erlang/OTP 27 and Elixir 1.18.3. We read a stable string 10,000 times and checked each result. Valkey 9.2.1 ran in Docker on the same Linux host. The TCP measurement excludes any network hop between hosts.

| Read path | p50 | p99 |
|---|---:|---:|
| Redix over TCP to the primary | 41 µs | 84 µs |
| Redix over a Unix socket to a local Valkey replica | 20 µs | 41 µs |
| Veidrodelis replica | 1 µs | 3 µs |

In a separate test, a Redix client in the same VM sent `INCR` pipelines to a local Redis 7.2 primary while 32 readers queried the Veidrodelis replica. We measured three one-second runs at the default 1 ms commit interval.

| Commands per pipeline | Completed updates/s | Final catch-up time |
|---:|---:|---:|
| 256 | 53,037 | 41.8 ms |
| 4,096 | 108,807 | 85.9 ms |

Throughput includes the client, primary and replica. Catch-up time runs from the last pipeline reply until the local counter reaches the expected value. This includes polling and scheduling delays. Individual writes can have different replication delays.

## Reproduce the measurements

Run from the repository root. Rebuild the release NIFs after running tests. Use the `standalone` rows from the point read benchmark. The synchronous write and concurrent point benchmarks repeat trials internally.

```sh
mix compile --force
for run in 1 2 3; do
  READERS=8 BATCH=8 OPS=300000 mix run --no-compile benchmark/point_reads.exs
done
for writers in 0 1 4; do
  READERS=8 WRITERS="$writers" RUNS=3 MS=500 mix run --no-compile benchmark/concurrent_points.exs
done
for batch in 8 64; do
  CORE_ONLY=1 OPS=100000 INTERVAL=0 BATCH="$batch" mix run --no-compile benchmark/writes.exs
done
```

For tuple matching, use the eight-reader rows. Run each asynchronous workload in a fresh VM. `BYTES=0` selects increments. A positive value selects `set`. `LAST_BYTES` overrides the final value size.

```sh
for run in 1 2 3; do
  env ETS_WRITE_CONCURRENCY=true WRITERS=1 WRITER=async \
    GROUPS=1000 ROWS=100 READERS=8 CASES=nested KINDS=set \
    LOADS=hot,hot+writer MS=400 mix run --no-compile benchmark/concurrent_matches.exs
  for sizes in 0:0 16:16 150:150 16:256; do
    BYTES="${sizes%:*}" LAST_BYTES="${sizes#*:}" MODES=async_tx READERS=0 MS=700 \
      mix run --no-compile benchmark/staged_writes.exs
  done
done
```

Use a stable string in database 0 for the latency test. Replace the arguments with the primary host and port, the local replica socket and the key. For throughput, set `PORT` to a disposable local primary that allows replication. The script writes temporary keys there. Repeat each pipeline size three times.

```sh
mix run benchmark/read_latency.exs HOST PORT LOCAL_REPLICA_SOCKET STRING_KEY
for size in 256 4096; do
  env PORT=6379 PIPELINE="$size" MODES="" READERS=32 mix run benchmark/staged_writes.exs
done
```
