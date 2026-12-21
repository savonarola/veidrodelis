# Benchmarks

Choose the workload closest to your application. For independent lookups, compare [local reads](#local-reads). For sustained writes, compare [concurrent reads and writes](#concurrent-reads-and-writes) and [batched updates](#batched-updates). For a local copy of a primary, see [replication](#replication).

We used release NIFs on Linux with an AMD Ryzen 7 8745HS, 16 logical CPUs, Erlang/OTP 27 and Elixir 1.18.3. Readers and producers are Elixir processes in the same VM. Rates sum all processes performing that operation. Tables report medians across runs. Read p99 is the time within which 99% of measured reads finished.

## Local reads

The read-only test uses 100,000 keys, 16-byte values and 32 fields per hash. The ETS `:set` has `read_concurrency: true`. It stores each hash field under `{key, field}`. The table shows millions of calls/s across five runs. A batch counts as one call.

| Query | Store | 1 reader | 4 readers | 8 readers |
|---|---|---:|---:|---:|
| `get` | ETS | 6.79 | 24.06 | 45.85 |
| `get` | Veidrodelis | 5.49 | 14.35 | 16.19 |
| `hget` | ETS | 6.10 | 22.39 | 38.02 |
| `hget` | Veidrodelis | 4.36 | 13.23 | 16.69 |
| 8 field lookups in a loop | ETS | 0.60 | 2.89 | 5.06 |
| `hmget` (8 fields) | Veidrodelis | 1.36 | 4.68 | 7.87 |
| 8 key lookups in a loop | ETS | 0.69 | 3.76 | 6.42 |
| `read_tx` (8 keys) | Veidrodelis | 1.10 | 3.25 | 5.68 |

ETS scaled better for single-key lookups. Veidrodelis read eight fields faster in one `hmget` call than ETS did in eight `lookup_element` calls.

For the eight-key comparison, ETS runs `Enum.map` over the keys and calls `:ets.lookup_element/4` once per key. Veidrodelis passes eight `get` commands to one `read_tx/3` call. Both return a list of results. We count each complete list as one query. The ETS loop provides no transaction across keys: a concurrent writer can change data between lookups. Veidrodelis holds a shared lock across the entire list. The same distinction applies to the eight-field comparison.

## Concurrent reads and writes

The following tests enable `read_concurrency` and `write_concurrency` on ETS. Each engine runs with the same number of producers. ETS producers write directly. Veidrodelis producers use `write_async/3` with the default 1 ms commit interval. Write throughput includes waiting for every producer's final ticket. Compare read and write rates together because producers submit as fast as they can.

### Random keys and hash fields

Each process cycles through 4,096 random locations drawn from the same 100,000 entries. Both engines use identical seeded sequences. All reads hit existing entries. Producers replace 16-byte values. ETS uses a public `:set`. Each trial lasts 500 ms. We ran three trials per configuration and timed one read in 127.

Rates below are millions of operations/s. The last column shows read latency in microseconds. Each pair lists **ETS / Veidrodelis**.

| Operations | Readers | Producers | Reads/s (M) | Writes/s (M) | Read p99 (µs) |
|---|---:|---:|---:|---:|---:|
| `get` / `set` | 1 | 4 | 4.87 / 3.34 | 18.91 / 1.44 | 0.52 / 0.61 |
| `get` / `set` | 8 | 4 | 29.99 / 16.03 | 10.12 / 1.18 | 0.60 / 0.78 |
| `get` / `set` | 32 | 1 | 45.78 / 26.19 | 0.41 / 0.43 | 0.66 / 0.96 |
| `get` / `set` | 32 | 2 | 38.83 / 25.11 | 0.66 / 0.54 | 0.74 / 0.96 |
| `get` / `set` | 32 | 4 | 33.94 / 24.73 | 1.85 / 0.60 | 0.85 / 0.97 |
| `hget` / `hset` | 1 | 4 | 3.67 / 1.17 | 15.16 / 0.94 | 0.66 / 1.09 |
| `hget` / `hset` | 8 | 4 | 21.42 / 8.62 | 7.16 / 0.77 | 0.82 / 1.00 |
| `hget` / `hset` | 32 | 1 | 29.49 / 18.55 | 0.45 / 0.39 | 0.89 / 1.02 |
| `hget` / `hset` | 32 | 2 | 27.00 / 18.41 | 0.71 / 0.42 | 0.94 / 1.03 |
| `hget` / `hset` | 32 | 4 | 19.54 / 17.40 | 1.67 / 0.42 | 1.30 / 1.04 |

### Nested tuple matching

Readers matched the same prefix in a set of 100,000 nested tuples. Each query returned 100 bindings. ETS used `:ordered_set`. Each trial lasted 500 ms. We measured three runs for ETS and six per Veidrodelis scan mode.

Paged scans release the lock between pages. Atomic scans hold it across the whole range. These results fit in one page of 512 entries. The paged call can run on a normal scheduler. The atomic call always uses a dirty CPU scheduler. Longer scans can show a different trade-off.

Read-only queries/s:

| Readers | ETS | Veidrodelis, paged | Veidrodelis, atomic |
|---:|---:|---:|---:|
| 1 | 89,008 | 74,811 | 66,593 |
| 8 | 605,302 | 523,866 | 386,571 |
| 32 | 639,053 | 698,913 | 568,073 |

With 32 readers, each producer alternately added and removed its own member outside the matching prefix. Each operation counted as one write. ETS can access different key ranges concurrently. Veidrodelis locks the store for each commit.

| Producers | Store | Queries/s | Completed writes/s | Read p99 |
|---:|---|---:|---:|---:|
| 1 | ETS | 642,357 | 129,523 | 37 µs |
| 1 | Veidrodelis, paged | 606,233 | 324,304 | 1,073 µs |
| 1 | Veidrodelis, atomic | 425,482 | 704,258 | 935 µs |
| 4 | ETS | 544,840 | 1,720,630 | 37 µs |
| 4 | Veidrodelis, paged | 553,371 | 405,796 | 1,250 µs |
| 4 | Veidrodelis, atomic | 418,577 | 803,837 | 976 µs |

With four producers, the ETS write rate ranged from 236,694 to 2,183,907 writes/s. Its read p99 was lower than either Veidrodelis scan mode.

## Batched updates

**Avoid tight loops of synchronous standalone writes.** Under contention, each queued call can wait for the commit timer. Submit independent writes with `write_async/3`. Use `write_tx_async/3` for an atomic group. Await the last ticket to confirm completion and check individual results for errors.

One producer incremented a counter while readers ran the paged match above. Each run lasted one second. We measured three runs at the default 1 ms interval, including the final wait and counter check. The last two columns describe the 32-reader runs.

| Submission | Updates/s, no readers | Updates/s, 32 readers | Queries/s | Read p99 |
|---|---:|---:|---:|---:|
| Individual increments | 1,652,486 | 375,021 | 622,227 | 1.05 ms |
| Transactions of 64 | 7,686,171 | 793,080 | 539,730 | 1.34 ms |

Transactions more than doubled update throughput with 32 readers. Read p99 rose from 1.05 to 1.34 ms.

### Uncontended write latency

One synchronous producer replaced existing values or incremented one counter with no readers. Small commands ran directly at both commit intervals. The table reports nanoseconds per update across five runs with 100,000 keys and 16-byte values. The ETS `:set` used `write_concurrency: true`.

| Operation | ETS | Veidrodelis, 0 ms | Veidrodelis, 1 ms |
|---|---:|---:|---:|
| `set` | 141 | 186 | 179 |
| `incr` | 87 | 143 | 139 |
| 8 × `set` | 85 (list) / 141 (loop) | 125 | 141 |
| 8 × `incr` | 19 (list) / 87 (loop) | 102 | 102 |

ETS accepts lists of objects in `:ets.insert/2` and lists of updates to one object in `:ets.update_counter/3`. A loop of individual ETS calls does not make the batch atomic. Veidrodelis `write_tx/3` can mix operations on different keys in one transaction.

## Replication

We read a stable string 10,000 times and checked each result. Valkey 9.2.1 ran in Docker on the same Linux host. The TCP measurement excludes any network hop between hosts.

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

Run from the repository root. Rebuild the release NIFs after running tests. Repeat the point read command five times and use the `standalone` rows. The write and concurrent point benchmarks repeat trials internally.

```sh
mix compile --force
READERS=1,4,8 COMMAND=get mix run benchmark/point_reads.exs
WRITERS=0,1,2,4 RUNS=3 MS=500 mix run benchmark/concurrent_points.exs
CORE_ONLY=1 OPS=30000 INTERVAL=0 mix run benchmark/writes.exs
CORE_ONLY=1 OPS=30000 INTERVAL=1 mix run benchmark/writes.exs
```

For tuple matching, run each case three times for ETS and six times for Veidrodelis. Repeat the counter benchmark three times.

```sh
for writers in 1 4; do
  env ETS_WRITE_CONCURRENCY=true WRITERS="$writers" WRITER=async \
    GROUPS=1000 ROWS=100 READERS=1,8,32 CASES=nested KINDS=set \
    LOADS=hot,hot+writer MS=500 mix run benchmark/concurrent_matches.exs
done
MODES=async,async_tx READERS=0,32 mix run benchmark/staged_writes.exs
```

Use a stable string in database 0 for the latency test. Replace the arguments with the primary host and port, the local replica socket and the key. For throughput, set `PORT` to a disposable local primary that allows replication. The script writes temporary keys there. Repeat each pipeline size three times.

```sh
mix run benchmark/read_latency.exs HOST PORT LOCAL_REPLICA_SOCKET STRING_KEY
for size in 256 4096; do
  env PORT=6379 PIPELINE="$size" MODES="" READERS=32 mix run benchmark/staged_writes.exs
done
```
