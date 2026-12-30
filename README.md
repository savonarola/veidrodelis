[![CI](https://github.com/savonarola/veidrodelis/actions/workflows/ci.yml/badge.svg)](https://github.com/savonarola/veidrodelis/actions/workflows/ci.yml)
[![Hex.pm Version](https://img.shields.io/hexpm/v/veidrodelis)](https://hex.pm/packages/veidrodelis)
[![Hex Docs](https://img.shields.io/badge/hex-docs-lightgreen.svg)](https://hexdocs.pm/veidrodelis/)
[![Coveralls](https://img.shields.io/coverallsCoverage/github/savonarola/veidrodelis)
](https://coveralls.io/github/savonarola/veidrodelis?branch=main)


# Veidrodelis

**Veidrodelis is a transactional, in-process data store for Elixir with Redis-like data structures.**

It works best under heavy read load with little write contention. Redis replication is a typical example: Veidrodelis applies updates from one ordered stream, and the application reads the local copy directly inside the BEAM VM.

Veidrodelis stores strings, hashes, lists, sets and sorted sets. Use ordered tuples for composite keys. Choose where updates come from:

| Source | How the local store gets its data |
| --- | --- |
| [Standalone](#standalone-storage) | The application writes directly to the local store. |
| [Redis or Valkey](#replication) | Load a snapshot and follow the replication stream. |
| [Kafka](doc/projections.md#kafka) | Replay retained records from every partition of a topic. Map records and tombstones to writes. |
| [MQTT](doc/projections.md#mqtt) | Subscribe to a topic filter. Map each publication to writes. |
| [PostgreSQL](doc/projections.md#postgresql) | Copy the published tables from one snapshot. Apply subsequent changes one transaction at a time. |

<img src="doc/veidrodelis.png" alt="Each store accepts local writes or follows one source. All reads run inside the BEAM." width="100%">

Every store uses the same [read functions](#read-operations), scans and Lua scripts. A store that follows an external source is called a *projection*. Write to the source as usual. Local reads can lag behind it.

[Live demo](https://veidrodelis-demo.rubybox.dev) · [API documentation](https://hexdocs.pm/veidrodelis/Veidrodelis.html)

### Choosing between Veidrodelis and ETS

Choose Veidrodelis when you need to fetch several fields in one call or read multiple keys from a consistent snapshot. Each store supports concurrent reads and commits one batch of updates at a time.

Choose ETS for concurrent writes to independent keys, fast synchronous counters or arbitrary Erlang terms.

For single-key lookups, performance depends on the access pattern and ETS table options. See the [benchmarks](#benchmarks) for read-only and mixed workloads.

## Installation

Add `veidrodelis` to your dependencies in `mix.exs`:

```elixir
def deps do
  [
    {:veidrodelis, "~> 0.3.0"}
  ]
end
```

Add only the clients you need: `{:kafka_ex, "~> 1.2.0"}`, `{:emqtt, "~> 1.16"}` or `{:postgrex, "~> 0.23.1"}`. Direct Redis and Valkey replication needs no client. Add `{:redix, "~> 1.5"}` for Sentinel or to issue writes.

The [projection guide](doc/projections.md) covers startup, callback examples, readiness, recovery and migration from flat Redis options.

### RocksDB storage

Memory is the default. To keep data on disk, install a C++20 compiler and libclang. Enable RocksDB in `config/config.exs` before compiling Veidrodelis:

```elixir
config :veidrodelis, rocksdb: true
```

Pass `storage` to `Veidrodelis.standalone_storage/1` or `Veidrodelis.start_link/1`. Use a separate directory for each store.

```elixir
alias Veidrodelis, as: V

{:ok, store} = V.standalone_storage(storage: {:rocksdb, path: "/var/lib/my_app/scores"})
{:ok, true} = V.set(store, 0, "round", "1")
{:ok, "1"} = V.get(store, 0, "round")
:ok = V.close(store)
```

`standalone_storage/1` returns `{:error, reason}` if RocksDB cannot open the directory. `V.close/1` drains pending writes and closes a standalone store for all holders. You can reopen the directory immediately after it returns. If you omit `close/1`, the writer drains pending writes and closes the database asynchronously when the VM collects the last standalone handle.

RocksDB writes to its write-ahead log on each commit. The default `sync: false` allows recent commits to be lost on power failure. Set `sync: true` inside the RocksDB options to wait for durable writes.

The writer serializes synchronous calls. With `sync: true`, each call waits for a separate disk sync. Adding writers does not share this cost. Group commands in `write_tx/3` or submit buffered writes with `write_async/3` to share a commit.

`HLEN` scans every field in a RocksDB hash. Its cost grows linearly with the number of fields. Avoid repeated calls on large hashes.

Each read transaction uses one snapshot. Each cursor page opens a new snapshot. An optimistic write can return `{:error, :conflict}`. The caller decides whether to retry. Check individual ticket results for buffered writes.

Projections commit source progress and data together. Use `source_id:` inside the RocksDB options to identify the source cluster and `version:` to identify the callback state format. An incompatible checkpoint prevents startup. Use a fresh directory to rebuild.

* Redis and Valkey require unfiltered replication and `on_write_error: :resync`. A full resync rebuilds the database in place. Reads are unavailable during the rebuild.
* Kafka and PostgreSQL callbacks must implement `dump(state)` to return a binary and `load(binary)` to return `{:ok, state}`. PostgreSQL requires `slot_type: :persistent` and forces synchronous commits before acknowledging changes.
* MQTT projections require memory storage.

#### Sorted sets on RocksDB

Avoid `ZREMRANGEBYRANK` and rank-based `ZRANGESTORE` on large sorted sets. RocksDB indexes `(score, member)` pairs. Finding a numerical rank can require a linear scan before the first write. This can delay every subsequent replicated update. Prefer `ZREMRANGEBYSCORE` for score cutoffs or `ZREM` for known members.

`ZRANK`, `ZREVRANK` and `ZCOUNT` can also scan the entire set. `ZRANGE` walks from the nearer end, so a small page near the middle can still be expensive. For pagination, continue with the returned cursor to preserve ties:

```elixir
cursor = V.zscan(store, 0, "scores", order_by: :score)
{:ok, rows, rest} = V.next(cursor, 20)
{:ok, more, rest} = V.next(rest, 20)
```

Consider denying `ZREMRANGEBYRANK` and `ZRANGESTORE` on the source application's writer accounts. See the [optional ACL rules](doc/acl.txt). Redis ACLs cannot restrict `ZRANGESTORE` by range mode. Denying it also blocks `BYSCORE` and `BYLEX`.

To compare engines, run `mix test test/veidrodelis/rocksdb/large_mutations_test.exs --include scale --trace` for matching 65 MiB workloads. Run `mix test test/veidrodelis/rocksdb --include timing --include scale --trace` for timings and the 1 GiB load and reopen test. The scale test uses direct I/O on Linux.

### Optional Redis and Valkey tuple module

Install `vdr_tuple` on the server if you want to send tuples from `redis-cli` or another client using `T.` commands. Standalone stores and clients that pack tuples with `Vdr.Tuple.pack/1` need no server module.

From a Linux checkout with Rust, Cargo, Make and a C compiler, build the module and start a local Redis server:

```sh
make -C redis-module
redis-server --loadmodule "$PWD/redis-module/build/vdr_tuple.so"
```

For Valkey, use `valkey-server` with the same option. See the [installation guide](redis-module/README.md#installation) for prerequisites, existing services, Docker and verification.

## Standalone storage

Suppose we keep the scores of players in a game. With ETS we could use the player id as the key and look up a player's score. To find the top ten players without scanning the table, we would also need an index ordered by score.

With a sorted set we can do both:

```elixir
alias Veidrodelis, as: V

{:ok, store} = V.standalone_storage()
{:ok, 2} = V.zadd(store, 0, "scores", [{100, "alice"}, {120, "bob"}])
{:ok, 130.0} = V.zincrby(store, 0, "scores", 30, "alice")
{:ok, 130.0} = V.zscore(store, 0, "scores", "alice")
{:ok, highest_scores} = V.zrange(store, 0, "scores", -10, -1)
top_ten = Enum.reverse(highest_scores)
```

The second argument (`0`) is the database number. Like an ETS table, a standalone store is local to one BEAM VM. Two VMs on the same host cannot share it.

> [!WARNING]
> Avoid synchronous writes (e.g. `V.zincrby/5`) in tight loops. Under contention, each call can wait for the next commit. If later writes do not depend on earlier results, use [`V.write_async/3`](#buffered-writes) and wait for the last ticket. Use `V.write_tx_async/3` when the updates must become visible together.

Both standalone storage engines keep the store available after the creator exits while another process holds a handle. The VM releases the store when it collects the last reference. Memory stores lose their data on VM restart.

Veidrodelis stores keys and values as binaries. Use [ordered tuples](#ordered-tuples-and-matching) to build composite keys, encode structured data and query it efficiently using prefix scans and structural pattern matching.

## Replication

Each projection has an ID and an explicit backend. Check `Veidrodelis.ready?(id)` before serving reads. Use `Veidrodelis.backend(id)` to identify the source and `Veidrodelis.status(id)` to distinguish initialization from a failed projection.

### Mapping scores from a stream

Suppose a compacted Kafka topic stores the latest score as a decimal integer keyed by player name. Map each record to a sorted set update. In this example a tombstone removes a player.

```elixir
defmodule Scores do
  @behaviour Vdr.Kafka.Projection
  def init(_), do: {:ok, "scores"}

  def handle_record(%{key: player, value: value}, _, key) do
    score = String.to_integer(value)
    {:ok, [{0, {:zadd, key, [{score, player}]}}], key}
  end

  def handle_tombstone(%{key: player}, _, key) do
    {:ok, [{0, {:zrem, key, [player]}}], key}
  end
end

Veidrodelis.start_link(id: :ranking, backend: {:kafka, [
  brokers: [{"localhost", 9092}], topic: "scores", callback_module: Scores
]})
```

By default the store becomes readable after replay. Call `Veidrodelis.zscore(:ranking, 0, "scores", "alice")` to read a score. The [MQTT](doc/projections.md#mqtt) and [PostgreSQL](doc/projections.md#postgresql) examples show how to map device messages and table rows.

### Redis and Valkey

Now suppose the game runs in several BEAM VMs and all players share the same ranking. We can keep the scores in Valkey and run a Veidrodelis replica in each VM.

Veidrodelis connects to Valkey using the Redis replication protocol. It loads the initial snapshot (RDB) and applies subsequent writes in the order they arrive.

```elixir
alias Veidrodelis, as: V

{:ok, vdr} = V.start_link(id: :my_vdr_id, backend: {:redis, [host: "localhost", port: 6379]})
{:ok, rdx} = Redix.start_link(host: "localhost", port: 6379)

# Write to the primary.
Redix.command!(rdx, ["ZINCRBY", "scores", "30", "alice"])
```

After the initial snapshot has loaded (`V.ready?(vdr)`), pass the projection ID to the same read functions:

```elixir
{:ok, score} = V.zscore(:my_vdr_id, 0, "scores", "alice")
{:ok, highest_scores} = V.zrange(:my_vdr_id, 0, "scores", -10, -1)
top_ten = Enum.reverse(highest_scores)
```

Replication is asynchronous. A successful `ZINCRBY` tells us that Valkey has updated the score. A local read may still return the old score. If you need to see your own write, [register a watch before writing](doc/about.md#7-watches-for-sync-writes).

This works well when reads are much more frequent than writes. Each memory replica needs enough memory for the whole dataset, and temporarily for two copies during a full resync. [Compare this with other ways to serve reads](doc/about.md#when-to-use-veidrodelis).

## Writing to a standalone store

### Buffered writes

Small synchronous writes such as `set` and `incr` can run immediately when the store is idle. If a reader holds the lock or an earlier write is pending, the caller queues the write and waits for its result. To submit a stream of writes, keep the last ticket and wait once:

```elixir
{:ok, first} = V.write_async(store, 0, {:set, "visits", "1"})
{:ok, last} = V.write_async(store, 0, {:incr, "visits"})
:ok = V.await(last)
{:ok, true} = V.result(first)
{:ok, 2} = V.result(last)
```

`V.await/1` covers all earlier submissions to the same store. Each ticket has its own result. Check `V.result/1` for individual errors. It returns `:pending` until completion. `V.committed?/1` checks completion without fetching the result. Dropping a ticket leaves the write queued. To submit a command list or Lua script as one transaction, use `V.write_tx_async/3`.

The first queued write schedules a commit after `commit_interval` milliseconds (default `1`). Set `commit_interval: 0` in `V.standalone_storage/1` to schedule immediately. A synchronous caller can pay this delay on every queued write. Scheduling and lock contention can add latency. Asynchronous producers can submit more work during the wait.

The queue holds up to 4,096 commands per store. A full queue triggers a commit. Submission waits for space when necessary. A larger transaction runs alone. Each script counts as one command. The limit counts commands, so large payloads can still use substantial memory. If the committer exits unexpectedly, waiting and submitting return `{:error, :committer_down}`. Create a new store before resuming writes.

### Write transactions

In the standalone example we can add a player to a hash of names and set the initial score in one operation:

```elixir
{:ok, [{:ok, 1}, {:ok, 1}]} = V.write_tx(store, 0, [
  {:hset, "names", "carol", "Carol"},
  {:zadd, "scores", [{0, "carol"}]}
])
```

If the write depends on a value we have to read first, we can use Lua. For example, award a bonus only to players who have joined the game:

```elixir
{:ok, script} = V.lua_load(store, """
if ts.hexists('names', 'carol') then
  return ts.zincrby('scores', 10, 'carol')
end
""")
{:ok, bonus_score} = V.write_tx(store, 0, script)
```

Other processes cannot read or write the store between commands. A command error does not stop a batch. A script error stops the script. Neither rolls back earlier writes.

### Write operations

Use any of the following operations directly, in a command list or through Lua `ts` functions.

| Group | Writes |
|---|---|
| Databases | `swapdb`, `flushdb`, `flushall` |
| Keys | `copy`, `move`, `move_key`, `rename`, `renamenx`, `del`, `unlink` |
| Strings | `set`, `setnx`, `mset`, `msetnx`, `msetex`, `getset`, `getdel`, `append`, `setrange`, `incr`, `incrby`, `decr`, `decrby` |
| Bits | `setbit`, `bitop`, `bitfield` |
| Hashes | `hset`, `hmset`, `hsetnx`, `hsetex`, `hdel`, `hgetdel`, `hincrby`, `hincrbyfloat` |
| Lists | `lpush`, `rpush`, `lpushx`, `rpushx`, `lpop`, `rpop`, `lpop_count`, `rpop_count`, `lset`, `ltrim`, `lrem`, `linsert`, `lmove`, `rpoplpush` |
| Sets | `sadd`, `srem`, `smove`, `sunionstore`, `sinterstore`, `sdiffstore` |
| Sorted sets | `zadd`, `zrem`, `zincrby`, `zpopmin`, `zpopmax`, `zremrangebyrank`, `zremrangebyscore`, `zremrangebylex`, `zunionstore`, `zinterstore`, `zdiffstore`, `zrangestore` |

Standalone stores do not expire keys or hash fields. Use `del` or `hdel` to
remove them explicitly. If a batch includes an expiration command, that entry
returns `{:error, reason}` and the remaining commands still run. `msetex` takes only key-value
pairs. `hsetex` takes a key, a condition (`:nx`, `:xx` or `nil`) and field-value
pairs. `unlink` uses the same local deletion as `del`. Pops return immediately.

Pass the function arguments after the database in each command tuple. Lua
uses arrays for tuples and lists, and strings for option atoms. For example,
`{:lmove, "in", "out", :right, :left}` corresponds to
`ts.lmove('in', 'out', 'right', 'left')`. In `hgetdel` and `bitfield` results,
Lua uses `false` for missing entries to preserve array positions.

### Replacing a dataset

To replace a dataset atomically, write to an inactive database first:

```elixir
{:ok, true} = V.mset(store, 1, [{"name", "Alice"}, {"rank", "3"}])
{:ok, true} = V.swapdb(store, 0, 1)
{:ok, true} = V.flushdb(store, 1)
```

To swap and clear under one lock, use
`V.write_tx(store, 1, [{:swapdb, 0}, {:flushdb}])`. The selected database
remains 1 after the swap. `flushall` clears every database.

## Replication compatibility

Veidrodelis replicates strings, hashes, lists, sets and sorted sets. We test the replication protocol against Valkey 9.1 and 9.2 and Redis 7.2. The parser supports RDB versions up to 12.

### Unsupported write commands

The following writes are not supported:

- `SORT … STORE`
- `RESTORE`
- `PFADD`, `PFMERGE`, and `PFCOUNT` when it updates the cached cardinality
- `GEOSEARCHSTORE` and `GEORADIUS … STORE`

Veidrodelis ignores stream commands. `GEOADD` replicates as `ZADD`.

By default, an unsupported or failed replicated write forces a full resync (`on_write_error: :resync`). Reads return `{:error, :diverged}` until the replacement snapshot is ready, and `get_replication_state/1` returns `:diverged`. Repeated resyncs back off up to `max_reconnect_delay_ms`. The delay resets after streaming has run for `max_reconnect_delay_ms`. `on_write_error: :log` logs write failures and keeps serving reads. Use it only if stale or incomplete reads are acceptable.

The `[:veidrodelis, :divergence]` telemetry event reports `%{count: 1}` with `:db`, `:command` (name), `:keys` (known keys), `:reason` and `:resync_delay_ms` (`nil` for `on_write_error: :log`). A transaction that exceeds `transaction_limit` reports `reason: :transaction_limit`. Logs and events omit command values.

> [!TIP]
> Use [Valkey ACLs](doc/acl.txt) to deny unsupported write commands.


> [!WARNING]
> Use `ZREMRANGEBYLEX` only when all members have the same score. Otherwise the result is undefined and the projection may differ from the primary.

### Replicated transactions

Veidrodelis buffers writes between `MULTI` and `EXEC` in the replication stream and applies them under one storage lock. The server also uses these boundaries for multi-write scripts and functions. Watches receive updates after commit.

The replica process groups live writes using the same `commit_interval` option. It commits pending writes before handling a watch change, an explicit ACK request or a disconnect. An open `MULTI` stays buffered across partial resynchronization until `EXEC`. Snapshot loading and streams with custom command filters apply batches synchronously.

**Migration:** The previous transaction marker is now an ordinary key. Use a server transaction or script to group writes.

```elixir
Redix.pipeline!(rdx, [
  ["MULTI"],
  ["SET", "account:123:balance", "1000"],
  ["SET", "account:456:balance", "2000"],
  ["SET", "transfer:789:amount", "100"],
  ["EXEC"]
])
```

`transaction_limit` defaults to 100,000 buffered commands. If a transaction exceeds the limit, the replica drops the buffer and requests a new snapshot. Reads return `{:error, :diverged}` until the replacement snapshot is ready. See [Unsupported Write Commands](#unsupported-write-commands) for failed writes. Ordinary reconnects keep serving the previous snapshot.

## Read operations

The following functions work on both standalone stores and replicas:

**String:** `get`

**List:** `llen`, `lrange`, `lscan`

**Set:** `smembers`, `scard`, `sismember`, `smismember`, `srandmember`, `sunion`, `sinter`, `sdiff`, `sintercard`, `sscan`

**Hash:** `hget`, `hmget`, `hgetall`, `hkeys`, `hvals`, `hlen`, `hexists`, `hstrlen`, `hrandfield`, `hscan`

**Sorted set:** `zscore`, `zcard`, `zrange`, `zrangebyscore`, `zrank`, `zrevrank`, `zcount`, `zscan`

Use `scan` for database keys. The older `first`, `next`, `last` and `prev` functions with a positional count are deprecated. Use the scan APIs below.

Negative counts for `hrandfield` and `srandmember` request samples with replacement. A request for more than one million entries returns an error.

### One-shot scans

Use `next` to fetch up to `limit:` results. Continue with the returned cursor. Use `all` to fetch all results. Its optional `limit:` controls how many entries each storage read examines (default 512). Set `limit: :infinity` for one atomic read.

| Scan | First page | All results |
|---|---|---|
| Database keys | `V.next(store, db, opts)` | `V.all(store, db, opts)` |
| Set | `V.snext(store, db, key, opts)` | `V.sall(store, db, key, opts)` |
| Hash | `V.hnext(store, db, key, opts)` | `V.hall(store, db, key, opts)` |
| List | `V.lnext(store, db, key, opts)` | `V.lall(store, db, key, opts)` |
| Sorted set | `V.znext(store, db, key, opts)` | `V.zall(store, db, key, opts)` |

```elixir
{:ok, ids, rest} = V.snext(store, 0, "users", encoding: :tuple, match: {"uk", :"$1"}, limit: 10)
{:ok, remaining} = V.all(rest)
{:ok, ids} = V.sall(store, 0, "users", encoding: :tuple, match: {"uk", :"$1"})
```

Pass the binary collection key before the scan options. You can omit the options when reading an entire collection. One-shot scans compile a match pattern during the first read. They keep the compiled pattern only if another page exists.

### Scan cursors

For repeated queries, keep the initial cursor. It reuses the compiled pattern and reads the current data each time.

A scan creates an immutable cursor without reading the store. Read up to `n` results with `V.next(cursor, n)`. Continue with the returned cursor. `:done` marks the end. You can pass `:done` to `next` or `all` to get an empty result.

```elixir
cursor = V.scan(store, 0, prefix: "user:", direction: :desc)
{:ok, first_page, rest} = V.next(cursor, 10)
{:ok, remaining} = V.all(rest, limit: 100)
```

Use `V.cursor_inspect/1` to view the scan and its position. Use `V.cursor_to_binary/1` to save it, including a continuation from a one-shot scan. Supply the store or replica when restoring it. Exhausted cursors round-trip as `:done`.

```elixir
{:ok, rows, rest} = V.snext(store, 0, "users", encoding: :tuple, match: {"uk", :"$1"}, limit: 10)
V.cursor_inspect(rest)
# Example with more rows available:
# %{status: :active, db: 0, kind: :set, key: "users",
#   options: %{encoding: :tuple, match: {"uk", :"$1"}}, position: {"uk", 10}}

bytes = V.cursor_to_binary(rest)
cursor = V.cursor_from_binary(store, bytes)
{:ok, next_rows, rest} = V.next(cursor, 10)
```

`Vdr.Tuple.pack/1` encodes the entire cursor as `{version, kind, {{field_id, value}, ...}}`. Readers ignore unknown field IDs in a supported version. Compatible extensions add optional fields. Breaking changes require a new version. Unsupported versions raise `ArgumentError`.

Scan kinds and options use numeric codes. A pattern encodes a wildcard as `{0}`, a binding as `{1, number}`, a literal as `{2, value}` and a tuple as `{3, elements}`. For example, `:"$1"` becomes `{1, 1}` and the literal binary `"$1"` becomes `{2, "$1"}`.

Only restore trusted binaries. They contain the query and its literal values. The decoder creates binding atoms `$0` through `$255` as needed. Higher-numbered binding atoms must already exist on the receiving VM. The restored cursor reads current data. Writes between pages can change the results, especially when list elements shift.

`V.all/2` returns all remaining results. `limit:` sets the number of entries examined per storage read. It defaults to 512. Between reads, writes can change the results. Use `V.all(cursor, limit: :infinity)` to read the remaining range atomically under one read lock. Writers wait for the read to finish. Both `next` and `all` return `{:error, reason}` on failure.

Choose at most one filter: `prefix:`, `from:`, `match:` or `match_object:`. The default direction is `:asc`. Use `from: {:inclusive, key}` to include the starting key or `from: {:exclusive, key}` to skip it. With `direction: :desc`, the scan proceeds toward smaller keys.

`hscan` returns `{field, value}` in field order. `lscan` uses zero-based list positions for `from:` and does not support `prefix:`.

`zscan` returns `{member, score}` in member order by default. Set `order_by: :score` to use the score index. Members with equal scores sort by member bytes. `direction: :desc` reverses both orders. In score order, `from: {:exclusive, score}` skips all members at that score. Use `min_score:` and `max_score:` to set inclusive bounds in either direction.

```elixir
cursor = V.zscan(store, 0, "scores",
  order_by: :score, direction: :desc, from: {:inclusive, 100.0})
{:ok, rows, rest} = V.next(cursor, 10)

# For members packed as {country, name}, return [name, score] in score order.
V.zscan(store, 0, "country_scores", encoding: :tuple,
  order_by: :score, min_score: 100, max_score: 200,
  match: {{"uk", :"$1"}, :"$2"})
|> V.all()
```

### Ordered tuples and matching

Use `Vdr.Tuple.pack/1` to store FoundationDB tuples. The encoded bytes sort by element, with shorter prefixes first. Put the fields you search most often at the start of the tuple.

Pass `nil`, binaries, nested tuples, integers and booleans directly. Tag other elements with `:utf8`, `:f32`, `:f64`, `:uuid` or `:versionstamp`. For example, `Vdr.Tuple.pack({42, {:utf8, "London"}, {:f32, 1.5}, nil})` produces the same bytes as `ts.pack({42, {utf8="London"}, {f32=1.5}, ts.null})` in Lua. See [Vdr.Tuple](lib/veidrodelis/tuple.ex) for validation rules and integer limits.

Use `encoding: :tuple` with `prefix:` or use `Vdr.Tuple.range/1` for binary bounds. A raw byte prefix for `{"a"}` also matches `{<<97, 0>>}` because FoundationDB escapes zero bytes.

The optional [Redis tuple module](redis-module/README.md#tuple-elements) accepts the same types with separate markers. For example, `T.SADD users { uk :int 42 :true }` stores the bytes of `Vdr.Tuple.pack({"uk", 42, true})` and replicates an ordinary `SADD`.

Append `UNPACK` to [commands that return tuples](redis-module/README.md#unpacking-command-replies), for example `T.SMEMBERS users UNPACK`. Use `UNPACK TYPED` to keep the type markers. Replies default to raw bytes.

```elixir
alias Veidrodelis, as: V
alias Vdr.Tuple, as: T

{:ok, store} = V.standalone_storage()
rows = [{"uk", "london", "alice"}, {"uk", "london", "bob"}, {"uk", "oxford", "chris"}]
{:ok, 3} = V.sadd(store, 0, "users", Enum.map(rows, &T.pack/1))

cursor = V.sscan(store, 0, "users", encoding: :tuple, prefix: {"uk", "london"})
{:ok, [{"uk", "london", "alice"}], rest} = V.next(cursor, 1)
{:ok, [{"uk", "london", "bob"}]} = V.all(rest)

names = V.sscan(store, 0, "users", encoding: :tuple, match: {"uk", "london", :"$1"})
{:ok, [["alice"], ["bob"]]} = V.all(names)

oxford = V.sscan(store, 0, "users", encoding: :tuple, match_object: {:_, "oxford", :_})
{:ok, [{"uk", "oxford", "chris"}]} = V.all(oxford)
```

`match:` returns bindings in variable number order. `match_object:` returns whole rows. Use `:_` to ignore a field. Repeat a variable to require equal values. A constant prefix narrows the scan of database keys, set members, hash fields or sorted set members. Lists always scan by position.

Scans default to `encoding: :binary`. Use `encoding: :tuple` to query and return packed tuples. The collection name stays binary. Prefixes, member starting points and patterns must match the declared encoding. For example, `V.sscan(store, 0, "users", prefix: {"uk"})` raises `ArgumentError` before reading the store. A malformed stored tuple returns `{:error, :invalid_tuple}` when read.

Use `{field_encoding, value_encoding}` for hashes. Each encoding is `:binary` or `:tuple`. The field encoding determines the type of the prefix and starting field.

```elixir
V.hset(store, 0, "orders", T.pack({"alice", "001"}), "paid")
orders = V.hscan(store, 0, "orders",
  encoding: {:tuple, :binary},
  match: {{"alice", :"$1"}, "paid"})
{:ok, [["001"]]} = V.all(orders)
```

### Read transactions

If we read a player's score and rank separately, the score may change between the two calls. To read both at the same time, use `read_tx/3`:

```elixir
# Use the standalone store from the first example, or pass :my_vdr_id for the replica.
{:ok, [{:ok, score}, {:ok, rank}]} = V.read_tx(store, 0, [
  {:zscore, "scores", "alice"},
  {:zrevrank, "scores", "alice"}
])
```

Each tuple contains the function name and the arguments after the database number. The results come back in the same order.

### Read transactions via Lua

Sometimes we don't know the key for the second read until we have the result of the first one. For example, suppose we store the owner's id under the item key and the owner's name in a separate hash:

```elixir
script = """
local owner_id = ts.get('item:456')
if not owner_id then return nil end
return ts.hget('user:' .. owner_id, 'name')
"""

{:ok, owner_name} = V.read_tx(store, 0, script)
```

Lua cursors use the same filters as Elixir cursors. Use `ts.pack` to store a tuple as a binary and `ts.unpack` to read it as a Lua array. For example, if `orders` has packed `{customer, order_id}` fields and binary status values, this query returns the IDs of Alice's paid orders:

```lua
local orders = ts.hscan("orders", {
  encoding = {"tuple", "binary"},
  match = {{"alice", ts.var(1)}, "paid"}
})
return ts.all(orders)
```

Each match returns an array of bindings, such as `{"order-42"}`. Use `match_object` to return the entire field and value instead. Use `ts.any` to ignore a value. The strings `"_"` and `"$1"` match literally.

To read one page, call `local rows, rest = ts.next(orders, 10)`. The original cursor stays valid. `rest` is `nil` when the scan ends. All pages in one script run in the same transaction.

Sorted set cursors return `{member, score}`. The older `ts.zfirst` and `ts.znext` functions return `{score, member}`. For example, count players with a non-zero score whose id starts with `guest:`:

```elixir
script = """
local count = 0
local batch_size = 10
local batch = ts.zfirst('scores', batch_size)

while #batch > 0 do
  for i = 1, #batch do
    local item = batch[i]
    local score = item[1]
    local member = item[2]
    if score ~= 0 and string.sub(member, 1, 6) == 'guest:' then
      count = count + 1
    end
  end

  local last_member = batch[#batch][2]
  batch = ts.znext('scores', last_member, batch_size)
end
return count
"""

{:ok, count} = V.read_tx(store, 0, script)
```

If you just need the members of a range, use `zrange` directly. The script holds the lock for the entire iteration.

`lua_load/2` compiles source into an opaque resource for reuse on this node. It previously returned a bytecode binary. Recompile saved scripts from source. `read_tx/3` accepts source text and compiled resources. Use a compiled script with the instance that compiled it. Calls through other instances wait for each other and reload the script each time the instance changes.

Run trusted scripts only. Source and compiled scripts share globals across reads and databases on the same VM. Use `local` for temporary values. A snapshot swap replaces the VM and resets its globals.

Scripts can use read-only storage functions through `ts`, basic Lua functions and the table, string and math libraries. Scripts cannot load modules, access files or run shell commands. `lua_memory_limit` defaults to 64 MiB per VM. The minimum is 1 MiB. `lua_instruction_limit` defaults to one million instructions per read, checked in blocks of 10,000. C library calls, including `string.find`, `match`, `gmatch` and `gsub`, can hold the storage lock without consuming Lua instructions. The instruction budget does not bound their runtime. Returned tables are limited to 64 levels and one million converted values. Exceeding a limit returns an error.

```elixir
# Compile once
script = "return ts.get('user:123:name')"
{:ok, compiled} = Veidrodelis.lua_load(:my_vdr_id, script)

# Reuse the compiled script
{:ok, result1} = Veidrodelis.read_tx(:my_vdr_id, 0, compiled)
{:ok, result2} = Veidrodelis.read_tx(:my_vdr_id, 0, compiled)
```

## Working with a replica

### Key watches

Reading replicated data is only one part of the story. We also frequently need to know when to make the reads, i.e. when the data is modified.

Using watches, one may subscribe to real-time notifications for specific keys or key prefixes and receive messages when matching keys are modified.

> [!NOTE]
>The watches may produce false positives, so the key's value may appear to be not modified even if a notification was issued.

```elixir
# Subscribe to key updates
:ok = Veidrodelis.watch(:my_vdr_id, 0, "user:123:name", :my_watch_ref)

# Subscribe to updates for every key with a prefix
:ok = Veidrodelis.watch_prefix(:my_vdr_id, 0, "user:123:", :my_prefix_watch_ref)

# Perform writes via Redix
Redix.command!(rdx, ["SET", "user:123:name", "Alice"])

# Receive notifications in your process
receive do
  {:my_watch_ref, %Vdr.WatchEvent.Update{command: cmd, db: db}} ->
    IO.inspect({:key_updated, cmd, db})
    # => {:key_updated, [...], 0}

  {:my_prefix_watch_ref, %Vdr.WatchEvent.Update{command: cmd, db: db}} ->
    IO.inspect({:prefix_updated, cmd, db})
end

# Unsubscribe when done
:ok = Veidrodelis.unwatch(:my_vdr_id, 0, "user:123:name")
:ok = Veidrodelis.unwatch_prefix(:my_vdr_id, 0, "user:123:")
```

The watches produce two types of events:

- Update event: `{ref, %Vdr.WatchEvent.Update{command: cmd, db: db}}`
  Sent when the watched key was modified during normal replication.
- Init event: `{ref, %Vdr.WatchEvent.Init{}}`
  Sent when Veidrodelis (re)connected and finished initialization of the local projection, i.e. reading the RDB snapshot.

Call `unwatch` and `unwatch_prefix` from the process that created the watch.
When they return, the mailbox of that process holds no events for the removed watch, and no new events for it arrive.
When another watch of the same process uses the same `ref`, the events for that `ref` stay in the mailbox.
Use a distinct `ref` for each watch to get the guarantee for every watch.

Watches have the following properties:
- Each process can watch the same key only once.
- Each process can watch the same prefix only once.
- Prefix watches are matched with a Rust radix tree and are scoped by database.
- Watches survive reconnections (automatically re-registered).
- Watches are cleaned up when the watching process terminates.
- The `command` field of an update contains the command from the replication stream, e.g. `["SET", "key", "value"]`.

### Reconnection

If the connection to Valkey drops, Veidrodelis continues to serve reads from the last projection. When a full resync is necessary, it builds the new projection alongside the old one and switches to it atomically.

```elixir
# Start Veidrodelis with reconnection enabled (default)
{:ok, vdr} = Veidrodelis.start_link(
  id: :my_vdr_id,
  backend: {:redis, [host: "localhost", port: 6379]},
  reconnect: true,
  reconnect_delay_ms: 1000,          # Initial delay: 1 second
  max_reconnect_delay_ms: 30_000     # Max delay: 30 seconds
)

state = Veidrodelis.Redis.get_replication_state(vdr)
```

During connection and initial sync the state can be `:init`, `:ping`, `:auth`, `:replconf_listening_port`, `:replconf_capa`, `:psync` or `:rdb_transfer`. Once the replica starts processing the command stream, the state is `:streaming`. A [failed replicated write](#unsupported-write-commands) can put the replica in the `:diverged` state.

### Handling expirations

Replicas ignore expiration metadata such as `PEXPIREAT`, `PERSIST`,
`HPEXPIREAT` and `HPERSIST`. Valkey decides when a key or hash field
expires. The replica removes it when the primary sends `DEL` or `HDEL`.
While disconnected, the local projection can retain expired data until it
resynchronizes.

### TLS

Direct replication connections with `ssl: true` verify the server certificate and hostname by default using the system trust store. For a private CA, pass `ssl_opts: [cacertfile: "/path/to/ca.pem"]`. To retain the previous behaviour, explicitly set `ssl_opts: [verify: :verify_none]`. Redix connections used for Sentinel discovery use Redix TLS defaults, including peer verification. Configure their trust roots through `:socket_opts`.

### Sentinel support

If you use Valkey Sentinel, Veidrodelis can ask the Sentinels for the address of the current primary or a replica.

```elixir
sentinel = [
    sentinels: [
      [host: "sentinel1.example.com", port: 26379],
      [host: "sentinel2.example.com", port: 26379],
      [host: "sentinel3.example.com", port: 26379]
    ],
    group: "myprimary",
    role: :primary,
    connect_opts: [timeout: 1000],
    replica_connect_opts: [username: "my_user", password: "secret"]
]

{:ok, vdr} = Veidrodelis.start_link(
  id: :my_vdr_id,
  backend: {:redis, [sentinel: sentinel]}
)

```

With `role: :primary`, every application node connects to the primary:

<img src="doc/primary-only.png" alt="Sentinel Primary" width="50%">

With `role: :replica`, a few Valkey replicas can serve many application nodes, reducing the load on the primary:

<img src="doc/primary-replicas.png" alt="Sentinel Primary and Replica" width="50%">

## Benchmarks

These medians come from one Linux host with 16 logical CPUs. See the [benchmark guide](doc/benchmarks.md) for latency percentiles, ETS settings and reproduction commands.

### Local reads

Millions of queries per second across eight readers, with no writers. ETS used a `:set` with `read_concurrency: true`. Each batch counts as one query.

| Query | ETS | Veidrodelis |
|---|---:|---:|
| `get` | 48.71 | 44.47 |
| `hget` | 42.48 | 31.55 |
| `hmget` (8 fields) | 5.16 | 11.10 |
| 8 keys (ETS loop vs. `read_tx`) | 6.58 | 8.10 |

For both eight-item rows, ETS calls `:ets.lookup_element/4` eight times and collects the results. The loop counts as one query. Each lookup is atomic, but a writer can change data between lookups. Veidrodelis holds one read lock across all eight reads.

### Ordered tuple scans

Eight readers repeatedly fetched one group from 100,000 set members. Rates count complete queries per second. ETS used `:ordered_set`. Veidrodelis used 512-entry pages.

| Results | ETS `match` | Veidrodelis, new cursor | Veidrodelis, reused cursor |
|---:|---:|---:|---:|
| 10 integer IDs | 5,638,119 | 3,533,291 | 8,534,493 |
| 100 integer IDs | 1,384,849 | 1,346,599 | 1,748,364 |
| 1,000 integer IDs | 101,757 | 172,990 | 178,338 |

Reusing the initial cursor helped most on short queries. The pattern and field types matter: for 100 binary IDs in nested tuples, ETS reached 663,047 queries/s and Veidrodelis reached 457,920 with a new cursor. See [tuple scans](doc/benchmarks.md#tuple-scans) for more patterns and [tuple membership](doc/benchmarks.md#tuple-membership) for the cost of packing a key.

### Concurrent reads and writes

Eight readers and one or four producers. ETS enabled both read and write concurrency. Veidrodelis producers submitted writes asynchronously. Write rates include the wait for the final commit.

| Workload | Producers | ETS reads/s | Veidrodelis reads/s | ETS writes/s | Veidrodelis writes/s |
|---|---:|---:|---:|---:|---:|
| `get` / `set` | 1 | 38.58M | 31.03M | 2.68M | 1.32M |
| `get` / `set` | 4 | 32.26M | 25.82M | 10.46M | 1.26M |
| `hget` / `hset` | 1 | 28.89M | 23.07M | 2.37M | 1.29M |
| `hget` / `hset` | 4 | 22.55M | 16.93M | 7.75M | 1.21M |

In a separate [standalone test](doc/benchmarks.md#batched-updates) with no readers, one producer sustained 13.51M updates/s by submitting transactions of 64 `set` commands on distinct keys with 16-byte values.

### Replication

We measured median and 99th-percentile latency for a single `GET` on the same host with Erlang/OTP 29:

| Read path | p50 | p99 |
|---|---:|---:|
| Valkey primary over TCP | 42.4 µs | 92.4 µs |
| Local Valkey replica over a Unix socket | 18.8 µs | 43.0 µs |
| Veidrodelis replica | 181 ns | 491 ns |

Replica reads can lag behind the primary. In a separate Redis test with 32 readers, the replica sustained 52k updates/s with 256 commands per pipeline and 79k with 4,096. After the last pipeline reply, the local counter took 13.2 ms and 33.1 ms respectively to catch up.

## Project name

The project name is a diacritic-less form of the Lithuanian word "veidrodėlis", meaning "a small/pocket mirror."

## License

[Apache 2.0](LICENSE)
