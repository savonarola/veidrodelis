# Benchmarks

Choose the workload closest to your application. For independent lookups, compare [local reads](#local-reads). For ordered sets, compare [tuple membership](#tuple-membership) and [tuple scans](#tuple-scans). For sustained writes, compare [concurrent reads and writes](#concurrent-reads-and-writes) and [batched updates](#batched-updates). For a local copy of a primary, see [replication](#replication).

We measured standalone storage at `4e1ac2f` with release NIFs on Linux, an AMD Ryzen 7 8745HS, 16 logical CPUs, Erlang/OTP 29 and Elixir 1.20.5. Readers and producers are Elixir processes in the same VM. Rates sum all processes performing that operation. Tables report medians across runs. Read p99 is the time within which 99% of measured reads finished.

## Local reads

The read-only test uses eight readers, 100,000 keys, 16-byte values and 32 fields per hash. The ETS `:set` has `read_concurrency: true`. It stores each hash field under `{key, field}`. The table shows millions of calls/s across three runs. A batch counts as one call.

| Query | ETS | Veidrodelis |
|---|---:|---:|
| `get` | 48.71 | 44.47 |
| `hget` | 42.48 | 31.55 |
| 8 fields (ETS loop vs. `hmget`) | 5.16 | 11.10 |
| 8 keys (ETS loop vs. `read_tx`) | 6.58 | 8.10 |

ETS led on individual keys and fields in this test. Veidrodelis completed 2.15 times as many eight-field queries and 1.23 times as many eight-key queries per second.

For the eight-key comparison, ETS runs `Enum.map` over the keys and calls `:ets.lookup_element/4` once per key. Veidrodelis passes eight `get` commands to one `read_tx/3` call. Both return a list of results. We count each complete list as one query. The ETS loop provides no transaction across keys: a concurrent writer can change data between lookups. Veidrodelis holds a shared lock across the entire list. The same distinction applies to the eight-field comparison.

### Tuple membership

We checked 100,000 `{group, id}` integer pairs in an ETS `:ordered_set` with `read_concurrency: true` and a Veidrodelis set. Each reader cycled through 4,096 seeded random hits for 300,000 calls. The benchmark checks the results and one miss before timing. Rates are millions of lookups/s across three fresh VMs.

| Readers | ETS `member` | Veidrodelis `sismember`, prepacked | Veidrodelis `pack` + `sismember` |
|---:|---:|---:|---:|
| 1 | 3.81 | 4.03 | 2.70 |
| 8 | 23.78 | 26.59 | 17.26 |

With eight readers, Veidrodelis led when callers already had the packed key. Packing each tuple during lookup reduced throughput by 35%, putting ETS ahead.

## Concurrent reads and writes

The following tests enable `read_concurrency` and `write_concurrency` on ETS. Each engine runs with the same number of producers. ETS producers write directly. Veidrodelis producers use `write_async/3` with the default 1 ms commit interval. Write throughput includes waiting for every producer's final ticket. Compare read and write rates together because producers submit as fast as they can.

### Random keys and hash fields

Each process cycles through 4,096 random locations drawn from the same 100,000 entries. Both engines use identical seeded sequences. All reads hit existing entries. Producers replace 16-byte values. ETS uses a public `:set`. Each trial lasts 500 ms. We ran three trials per configuration and timed one read in 127.

All runs used eight readers. Rates are millions of operations/s. Each pair lists **ETS / Veidrodelis**.

| Operations | Producers | Reads/s (M) | Writes/s (M) | Read p99 (ns) |
|---|---:|---:|---:|---:|
| `get` / `set` | 0 | 46.21 / 57.80 | 0 / 0 | 411 / 351 |
| `get` / `set` | 1 | 38.58 / 31.03 | 2.68 / 1.32 | 470 / 491 |
| `get` / `set` | 4 | 32.26 / 25.82 | 10.46 / 1.26 | 551 / 531 |
| `hget` / `hset` | 0 | 33.50 / 44.07 | 0 / 0 | 541 / 401 |
| `hget` / `hset` | 1 | 28.89 / 23.07 | 2.37 / 1.29 | 611 / 581 |
| `hget` / `hset` | 4 | 22.55 / 16.93 | 7.75 / 1.21 | 792 / 691 |

Veidrodelis led on both lookups without writers in this test. The [local reads](#local-reads) test uses different input sequences, timing and ETS options. Neither test alone predicts which store will serve individual lookups faster in your application.

With writers, ETS sustained more reads and writes. Veidrodelis serializes commits per store. Increasing producers from one to four left its write rate near 1.3 million updates/s. Read p99 was similar, though Veidrodelis recorded more reads over 100 µs.

### Tuple scans

All readers repeatedly queried the same group in a set of 100,000 members. We varied the number of groups so each query returned exactly 10, 100 or 1,000 results. We ran three 400 ms trials per configuration in fresh VMs. The benchmark checks result counts, values and order before timing.

ETS stores each tuple as the key of a one-element row in an `:ordered_set`. Veidrodelis stores the packed tuple in a set. Both stores build the pattern on each call unless the table specifies a reused cursor. The reused case keeps the initial cursor and reads from the beginning each time.

Paged scans release the lock after each page of up to 512 entries and can run on a normal scheduler. Atomic scans hold the lock across the entire range and use a dirty CPU scheduler. Only the 1,000-result queries cross a page boundary here.

The integer case matches `{group, :"$1"}` with a binary group and an integer ID. The nested case matches `{{"a", "b"}, {group, :"$1"}}` with binary IDs.

The other cases use `{group, id, id, group}` with binary fields:

- Wildcards: `{group, :"$1", :_, :_}` returns the first ID.
- Repeated binding: `{group, :"$1", :"$1", :_}` also checks that the IDs match.
- Full object: `match_object` with `{group, :_, :_, :_}` returns all four fields. ETS includes its one-element wrapper in the timed result. The benchmark removes it only when checking equality.

#### Integer IDs

Queries per second with no writers. The paged and atomic columns include cursor construction. The reused column uses paged reads.

| Readers | Results | ETS `match` | Paged | Atomic | Reused |
|---:|---:|---:|---:|---:|---:|
| 1 | 10 | 801,370 | 526,519 | 289,275 | 1,262,103 |
| 1 | 100 | 199,950 | 184,006 | 149,369 | 241,518 |
| 1 | 1,000 | 14,830 | 23,850 | 24,899 | 24,259 |
| 8 | 10 | 5,638,119 | 3,533,291 | 919,676 | 8,534,493 |
| 8 | 100 | 1,384,849 | 1,346,599 | 704,152 | 1,748,364 |
| 8 | 1,000 | 101,757 | 172,990 | 158,020 | 178,338 |

With eight readers, reusing the initial cursor increased throughput by 142% at 10 results and 3% at 1,000. At 1,000 results, a fresh paged scan returned 1.70 times as many result lists per second as ETS.

#### Binary fields

Queries per second with no writers. Each pair lists **ETS / Veidrodelis paged**. Each query builds a fresh pattern. ETS led in every case below.

| Pattern | Readers | 10 results | 100 results | 1,000 results |
|---|---:|---:|---:|---:|
| Wildcards | 1 | 714,714 / 367,302 | 157,674 / 76,157 | 12,037 / 7,910 |
| Wildcards | 8 | 5,103,157 / 2,500,564 | 1,138,691 / 535,969 | 81,635 / 57,827 |
| Repeated binding | 1 | 716,017 / 328,264 | 150,036 / 67,563 | 11,184 / 7,109 |
| Repeated binding | 8 | 5,032,030 / 2,277,616 | 1,044,926 / 472,059 | 76,433 / 51,468 |
| Full object | 1 | 668,496 / 328,096 | 107,522 / 56,224 | 9,028 / 6,097 |
| Full object | 8 | 4,555,773 / 2,268,413 | 762,231 / 392,501 | 64,068 / 43,449 |
| Nested | 1 | 423,411 / 313,975 | 95,657 / 67,201 | 7,963 / 7,060 |
| Nested | 8 | 3,126,979 / 2,157,155 | 663,047 / 457,920 | 53,167 / 50,421 |

### Nested tuple matching

Eight readers matched the same group of 100 nested tuples. Each query returned 100 bindings.

The producer alternately added and removed a member outside the matching prefix. Each operation counted as one write.

| Producers | Store | Queries/s | Completed writes/s | Read p99 |
|---:|---|---:|---:|---:|
| 0 | ETS | 663,047 | 0 | 21 µs |
| 0 | Veidrodelis, paged | 457,920 | 0 | 27 µs |
| 0 | Veidrodelis, atomic | 371,481 | 0 | 32 µs |
| 1 | ETS | 585,996 | 4,454,855 | 26 µs |
| 1 | Veidrodelis, paged | 341,053 | 1,147,679 | 194 µs |
| 1 | Veidrodelis, atomic | 292,223 | 1,422,573 | 220 µs |

## Batched updates

**Avoid tight loops of synchronous standalone writes.** Under contention, each queued call can wait for the commit timer. Submit independent writes with `write_async/3`. Use `write_tx_async/3` for an atomic group. Await the last ticket to confirm completion and check individual results for errors.

One standalone producer submitted asynchronous transactions with no readers. Each transaction updated the same 64 distinct eight-byte keys. Each rate counts individual updates and includes the wait for the final commit. We ran each workload three times in fresh VMs for 700 ms at the default 1 ms commit interval.

| Commands per transaction | Updates/s |
|---|---:|
| 64 increments | 12.83M |
| 64 sets, 16-byte values | 13.51M |
| 64 sets, 150-byte values | 5.62M |
| 63 sets with 16-byte values, then one with a 256-byte value | 5.56M |

An oversized command makes the whole transaction use the saved Erlang term. When that command comes last, the store discards the work it did to pack the preceding commands. These rates measure local commits. See [replication](#replication) for end-to-end throughput.

### Uncontended write latency

One synchronous producer replaced existing values or incremented counters with no readers. Each batch touched distinct keys. The table reports nanoseconds per update across five runs with 100,000 keys and 16-byte values. The ETS `:set` used `write_concurrency: true`. Veidrodelis used a 0 ms commit interval. We measured individual operations in the run with batches of eight.

| Operation | ETS | Veidrodelis |
|---|---:|---:|
| `set` | 149 | 167 |
| `incr` | 87 | 132 |
| 8 × `set` | 80 (list) / 238 (loop) | 94 |
| 8 × `incr` | 89 (loop) | 79 |
| 64 × `set` | 74 (list) / 141 (loop) | 173 |
| 64 × `incr` | 95 (loop) | 126 |

ETS accepts lists of objects in `:ets.insert/2`. The list form of `:ets.update_counter/3` updates only one object, so the benchmark uses a loop for distinct counters. A loop of individual ETS calls does not make the batch atomic. Veidrodelis `write_tx/3` can mix operations on different keys in one transaction.

## Replication

We measured replication at `34fb79e` with release NIFs, Erlang/OTP 29.2.1 and Elixir 1.20.5. We report the median of three runs per workload. Each run used a fresh VM. Valkey 9.2.1 and Redis 7.2.17 ran in Docker on the same Linux host.

For each read path, we warmed up with 100 reads, then timed 10,000 reads of a stable 16-byte string. We checked every result. We timed reads in nanoseconds to capture sub-microsecond latencies. The TCP measurement excludes any network hop between hosts.

| Read path | p50 | p99 |
|---|---:|---:|
| Redix over TCP to the Valkey primary | 42.4 µs | 92.4 µs |
| Redix over a Unix socket to a local Valkey replica | 18.8 µs | 43.0 µs |
| Veidrodelis replica | 181 ns | 491 ns |

In a separate test, a Redix client in the same VM sent `INCR` pipelines to a local Redis 7.2 primary while 32 readers queried the Veidrodelis replica. We measured three one-second runs at the default 1 ms commit interval.

| Commands per pipeline | Completed updates/s | Final catch-up time |
|---:|---:|---:|
| 256 | 52,321 | 13.2 ms |
| 4,096 | 79,140 | 33.1 ms |

Throughput includes the client, primary and replica. Catch-up time runs from the last pipeline reply until the local counter reaches the expected value. This includes polling and scheduling delays. Individual writes can have different replication delays.

## Reproduce the measurements

Run from the repository root. Rebuild the release NIFs after running tests. Use the `standalone` rows from the point read benchmark. The synchronous write and concurrent point benchmarks repeat trials internally.

```sh
mix compile --force
for run in 1 2 3; do
  READERS=8 BATCH=8 OPS=300000 mix run --no-compile benchmark/point_reads.exs
  COMMAND=member READERS=1,8 OPS=300000 mix run --no-compile benchmark/point_reads.exs
done
for writers in 0 1 4; do
  READERS=8 WRITERS="$writers" RUNS=3 MS=500 mix run --no-compile benchmark/concurrent_points.exs
done
for batch in 8 64; do
  CORE_ONLY=1 OPS=100000 INTERVAL=0 BATCH="$batch" mix run --no-compile benchmark/writes.exs
done
```

For tuple matching, keep the total at 100,000 members as the result count changes. Use the same `ROWS` and `GROUPS` in all three trials of each case.

```sh
for run in 1 2 3; do
  for rows in 10 100 1000; do
    env ETS_WRITE_CONCURRENCY=true GROUPS=$((100000 / rows)) ROWS="$rows" \
      READERS=1,8 CASES=integer,prefix,nested,repeated,object KINDS=set \
      LOADS=hot MS=400 mix run --no-compile benchmark/concurrent_matches.exs
  done
  env ETS_WRITE_CONCURRENCY=true WRITERS=1 WRITER=async \
    GROUPS=1000 ROWS=100 READERS=1,8 CASES=nested KINDS=set \
    LOADS=hot+writer MS=400 mix run --no-compile benchmark/concurrent_matches.exs
done
```

Run each asynchronous workload in a fresh VM. `BYTES=0` selects increments. A positive value selects `set`. `LAST_BYTES` overrides the final value size.

```sh
for run in 1 2 3; do
  for sizes in 0:0 16:16 150:150 16:256; do
    BYTES="${sizes%:*}" LAST_BYTES="${sizes#*:}" MODES=async_tx READERS=0 MS=700 \
      mix run --no-compile benchmark/staged_writes.exs
  done
done
```

Use a stable 16-byte string in database 0 for the latency test. Replace the arguments with the primary host and port, the local replica socket and the key. For throughput, set `PORT` to a disposable local primary that allows replication. The script writes temporary keys there.

```sh
for run in 1 2 3; do
  mix run --no-compile benchmark/read_latency.exs HOST PORT LOCAL_REPLICA_SOCKET STRING_KEY
done
for run in 1 2 3; do
  for size in 256 4096; do
    env PORT=6379 PIPELINE="$size" MODES="" READERS=32 MS=1000 INTERVAL=1 \
      mix run --no-compile benchmark/staged_writes.exs
  done
done
```
