[![CI](https://github.com/savonarola/veidrodelis/actions/workflows/ci.yml/badge.svg)](https://github.com/savonarola/veidrodelis/actions/workflows/ci.yml)
[![Hex.pm Version](https://img.shields.io/hexpm/v/veidrodelis)](https://hex.pm/packages/veidrodelis)
[![Hex Docs](https://img.shields.io/badge/hex-docs-lightgreen.svg)](https://hexdocs.pm/veidrodelis/)
[![Coveralls](https://img.shields.io/coverallsCoverage/github/savonarola/veidrodelis)
](https://coveralls.io/github/savonarola/veidrodelis?branch=main)


# Veidrodelis

**In-process storage for Elixir**

Veidrodelis provides Redis-like data structures (strings, hashes, lists, sets and sorted sets) inside the Erlang virtual machine (BEAM).

It targets workloads with many concurrent readers and a few producers that submit ordered writes. Readers can query sorted sets, match nested tuples and read several keys atomically. The store groups pending writes into batches. A synchronous writer waits for each commit.

There are two ways to use it:

- [Standalone](#standalone-storage). Create a store and pass its handle to other Elixir processes in the same BEAM VM. They can read and write several keys in one transaction.
- [As a replica](#replication). If the data already lives in Valkey, each BEAM VM can keep a local copy. You write to Valkey as usual and read from Veidrodelis without a network round trip.

<img src="doc/veidrodelis.png" alt="Standalone: the application reads and writes locally. Replica: the application writes to Valkey via Redix and reads from a local copy maintained by Veidrodelis." width="100%">

In both cases you use the same [read functions](#read-operations). You can also pass a list of commands or a Lua script to `read_tx/3` to read several values atomically.

[Live demo](https://veidrodelis-demo.rubybox.dev) · [API documentation](https://hexdocs.pm/veidrodelis/Veidrodelis.html)

### When to use ETS instead

Choose ETS for independent key lookups, low-latency synchronous writes or arbitrary Erlang terms. In our [benchmarks](#benchmarks), ETS scaled better for single-key reads and completed synchronous writes much faster. Veidrodelis is useful when you need a consistent view across keys, built-in collection indexes or a local copy of Valkey data.

## Installation

Add Veidrodelis to the dependencies in `mix.exs`:

```elixir
def deps do
  [
    {:veidrodelis, "~> 0.2.0"}
  ]
end
```

Add `{:redix, "~> 1.5"}` if you use Sentinel or want to write to Valkey using Redix.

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

The VM releases the store when it collects the last reference to it. The data does not survive a VM restart.

ETS can store arbitrary Erlang terms. Veidrodelis uses binary keys and values.

## Replication

Now suppose the game runs in several BEAM VMs and all players share the same ranking. We can keep the scores in Valkey and run a Veidrodelis replica in each VM.

Veidrodelis connects to Valkey using the Redis replication protocol. It loads the initial snapshot (RDB) and applies subsequent writes in the order they arrive. We call this local copy a *projection*.

```elixir
alias Veidrodelis, as: V

{:ok, vdr} = V.start_link(id: :my_vdr_id, host: "localhost", port: 6379)
{:ok, rdx} = Redix.start_link(host: "localhost", port: 6379)

# Write to the primary.
Redix.command!(rdx, ["ZINCRBY", "scores", "30", "alice"])
```

After the initial snapshot has loaded (`V.get_replication_state(vdr) == :streaming`), we can read the scores locally. We use the same functions as before, passing the replica id instead of the standalone store:

```elixir
{:ok, score} = V.zscore(:my_vdr_id, 0, "scores", "alice")
{:ok, highest_scores} = V.zrange(:my_vdr_id, 0, "scores", -10, -1)
top_ten = Enum.reverse(highest_scores)
```

Replication is asynchronous. A successful `ZINCRBY` tells us that Valkey has updated the score. A local read may still return the old score. If you need to see your own write, [register a watch before writing](doc/about.md#7-watches-for-sync-writes).

This works well when reads are much more frequent than writes. Each replica needs enough memory for the whole dataset, and temporarily for two copies during a full resync. [Compare this with other ways to serve reads](doc/about.md#when-to-use-veidrodelis).

## Writing to a standalone store

### Buffered writes

Ordinary writes wait for a commit. To submit a stream of writes, keep the last ticket and wait once:

```elixir
{:ok, first} = V.write_async(store, 0, {:set, "visits", "1"})
{:ok, last} = V.write_async(store, 0, {:incr, "visits"})
:ok = V.await(last)
{:ok, true} = V.result(first)
{:ok, 2} = V.result(last)
```

`V.await/1` covers all earlier submissions to the same store. Each ticket has its own result. Check `V.result/1` for individual errors. It returns `:pending` until completion. `V.committed?/1` checks completion without fetching the result. Dropping a ticket leaves the write queued. To submit a command list or Lua script as one transaction, use `V.write_tx_async/3`.

The first queued write schedules a commit after `commit_interval` milliseconds (default `1`). Set `commit_interval: 0` in `V.standalone_storage/1` to schedule immediately. Scheduling and lock contention can add latency. A sequential writer waits for each commit, so use asynchronous submissions for throughput.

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

Readers cannot observe intermediate changes in the affected databases. A command error does not stop a batch. A script error stops the script. Neither rolls back earlier writes.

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

### Publishing a key from another database

Suppose readers use a price list in database 0. You can spend several minutes building a replacement hash in database 1. Writes confined to database 1 leave database 0 available to readers.

```elixir
{:ok, _} = V.hset(store, 1, "prices", "apple", "120")
{:ok, _} = V.hset(store, 1, "prices", "pear", "150")
{:ok, true} = V.move(store, 1, "prices", 0, true)
```

The final `true` replaces the live key. `move` transfers the hash and removes it from database 1. Use `V.copy(store, 1, "prices", "prices", true, 0)` to keep the staging copy. Copying a large hash takes more work than moving it.

The committer locks every database touched by the batch. The batch containing `move` or `copy` locks both databases. If you submit the staging writes asynchronously, await the last ticket before publishing to put the transfer in a separate batch. Check individual results for errors. Lua writes and `flushall` lock all databases.

### Replacing a dataset

To replace a dataset atomically, write to an inactive database first:

```elixir
{:ok, true} = V.mset(store, 1, [{"name", "Alice"}, {"rank", "3"}])
{:ok, true} = V.swapdb(store, 0, 1)
{:ok, true} = V.flushdb(store, 1)
```

To swap and clear in one transaction, use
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

Veidrodelis buffers writes between `MULTI` and `EXEC` in the replication stream and locks all affected databases before applying the transaction. The server also uses these boundaries for multi-write scripts and functions. Watches receive updates after commit.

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

Use `scan` for database keys. The `first`, `next`, `last` and `prev` functions that take a store or replica id are deprecated. Use a scan cursor with `next/2` or `all/2`.

Negative counts for `hrandfield` and `srandmember` request samples with replacement. A request for more than one million entries returns an error.

### Scan cursors

A scan creates an immutable cursor without reading the store. Read up to `n` results with `V.next(cursor, n)`. Continue with the returned cursor. `:done` marks the end. You can pass `:done` to `next` or `all` to get an empty result.

```elixir
cursor = V.scan(store, 0, prefix: "user:", direction: :desc)
{:ok, first_page, rest} = V.next(cursor, 10)
{:ok, remaining} = V.all(rest, limit: 100)
```

`V.all/2` returns all remaining results. `limit:` sets the number of entries examined per storage read. It defaults to 512. Between reads, writes can change the results. Use `V.all(cursor, limit: :infinity)` to read the remaining range atomically under one read lock. Commits that touch that database wait for the read to finish. Both `next` and `all` return `{:error, reason}` on failure.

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

Use `Vdr.Tuple.pack/1` to store nested tuples of binaries. The encoded bytes sort by element, with shorter prefixes first. Put the fields you search most often at the start of the tuple.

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

Scripts can use read-only storage functions through `ts`, basic Lua functions and the table, string and math libraries. Scripts cannot load modules, access files or run shell commands. `lua_memory_limit` defaults to 64 MiB per VM. The minimum is 1 MiB. `lua_instruction_limit` defaults to one million instructions per read, checked in blocks of 10,000. C library calls, including `string.find`, `string.match` and `string.gsub`, can hold database locks without consuming Lua instructions. The instruction budget does not bound their runtime. Returned tables are limited to 64 levels and one million converted values. Exceeding a limit returns an error.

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
  host: "localhost",
  port: 6379,
  reconnect: true,
  reconnect_delay_ms: 1000,          # Initial delay: 1 second
  max_reconnect_delay_ms: 30_000     # Max delay: 30 seconds
)

state = Veidrodelis.get_replication_state(vdr)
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
{:ok, vdr} = Veidrodelis.start_link(
  id: :my_vdr_id,
  sentinel: [
    sentinels: [
      [host: "sentinel1.example.com", port: 26379],
      [host: "sentinel2.example.com", port: 26379],
      [host: "sentinel3.example.com", port: 26379]
    ],
    group: "myprimary",
    role: :primary,
    timeout: 1000
  ],
  username: "my_user",
  password: "secret"
)

```

With `role: :primary`, every application node connects to the primary:

<img src="doc/primary-only.png" alt="Sentinel Primary" width="50%">

With `role: :replica`, a few Valkey replicas can serve many application nodes, reducing the load on the primary:

<img src="doc/primary-replicas.png" alt="Sentinel Primary and Replica" width="50%">

## Benchmarks

We ran these benchmarks on Linux (AMD Ryzen 7 8745HS, Erlang/OTP 27, Elixir 1.18.3). The point read and synchronous write benchmarks use 100,000 keys and 16-byte values. They report the median of five runs. The ETS `:set` uses `read_concurrency: true` for the read benchmark and `write_concurrency: true` for the write benchmark.

### Local reads

Throughput in **millions of calls per second**, summed over all readers. A reader is an Elixir process. A batch of eight reads counts as one call.

| Operation | Store | 1 reader | 4 readers | 8 readers |
|---|---|---:|---:|---:|
| `get` | ETS | 6.79 | 24.06 | 45.85 |
| | Veidrodelis | 5.49 | 14.35 | 16.19 |
| `hget` | ETS | 6.10 | 22.39 | 38.02 |
| | Veidrodelis | 4.36 | 13.23 | 16.69 |
| `hmget` (8 fields) | ETS | 0.60 | 2.89 | 5.06 |
| | Veidrodelis | 1.36 | 4.68 | 7.87 |
| `read_tx` (8 keys) | ETS | 0.69 | 3.76 | 6.42 |
| | Veidrodelis | 1.10 | 3.25 | 5.68 |

ETS scales better for single-key lookups in this test. For hashes we store each field under `{key, field}` in ETS. Reading eight fields takes eight `:ets.lookup_element/4` calls or one `Veidrodelis.hmget/4` call. The ETS loops for `hmget` and `read_tx` can observe changes between lookups. Veidrodelis holds a shared lock across each batch.

### Local writes

Time in **nanoseconds per update** with one synchronous writer and `commit_interval: 0`. `set` replaces existing values. All increments update the same counter.

| Operation | ETS | Veidrodelis |
|---|---:|---:|
| `set` | 182 | 3,605 |
| `incr` | 97 | 3,013 |
| 8 × `set` | 89 (list) / 148 (loop) | 762 |
| 8 × `incr` | 20 (list) / 88 (loop) | 550 |

For batches, ETS accepts a list of objects in `:ets.insert/2` or a list of updates to one object in `:ets.update_counter/3`. Both were faster than `write_tx/3` here. With `write_tx/3` you can also mix operations on different keys. A loop of individual ETS calls does not make the batch atomic.

### Nested tuple matching

Each reader matched the same prefix in a set of 100,000 nested tuples. Each query returned 100 bindings. Both ETS `:ordered_set` configurations used `read_concurrency: true`. We varied `write_concurrency` to show how it affects this workload.

The results fit in one page of 512 entries. For longer scans, paged reads release the lock between pages. Atomic reads hold it across the entire scan.

Each measurement lasted 500 ms. We report medians of three runs per ETS configuration and six runs per Veidrodelis scan mode.

#### Read-only throughput

Completed queries per second across all readers:

| Readers | ETS, concurrent writes off | ETS, concurrent writes on | Paged | Atomic |
|---:|---:|---:|---:|---:|
| 1 | 87,800 | 89,008 | 74,811 | 66,593 |
| 8 | 499,598 | 605,302 | 523,866 | 386,571 |
| 32 | 558,257 | 639,053 | 698,913 | 568,073 |

#### 32 readers and one writer

The writer repeatedly added and removed a member outside the matching prefix. Each addition and removal counted as one write. The writer waited for each operation to finish. Veidrodelis used the default 1 ms commit interval. Read the two columns together: a slower synchronous writer leaves more time for readers.

| Store | Queries/s | Writes/s |
|---|---:|---:|
| ETS, concurrent writes off | 370,835 | 14,618 |
| ETS, concurrent writes on | 634,002 | 358,764 |
| Veidrodelis, paged | 652,483 | 149 |
| Veidrodelis, atomic | 534,682 | 353 |

With concurrent writes enabled, ETS sustained nearly its read-only throughput while completing far more writes. This workload lets ETS read and write different key ranges. Both Veidrodelis operations use the same database, so the writer needs exclusive access to that database.

### Pipelined counter updates

One writer incremented a separate counter while 32 readers ran the same paged match. Each transaction contained 64 increments. The asynchronous writer waited only for the last ticket. Throughput includes that wait and verification of the final counter. These are medians of three one-second runs at the default 1 ms interval. The rates measure completed updates across the run. They do not measure the latency of an individual write.

| API | Updates/s without readers | Updates/s with 32 readers | Queries/s | Read p99 |
|---|---:|---:|---:|---:|
| `incr` | 499 | 139 | 661,626 | 1.06 ms |
| `write_async` | 1,869,400 | 370,185 | 604,294 | 1.10 ms |
| `write_tx` | 31,777 | 8,823 | 660,306 | 1.08 ms |
| `write_tx_async` | 5,919,824 | 748,358 | 550,155 | 1.25 ms |

With 32 readers, `write_async` averaged 2,701 updates per commit. `write_tx_async` averaged 4,074. Larger batches increased write throughput and read tail latency.

### Replication throughput

Buffering reduced end-to-end replication throughput in this test. A Redix client in the same VM sent pipelines of `INCR` commands to a local Redis 7.2 primary while 32 readers queried the replica. We timed each run through the final counter becoming visible locally. The table shows median updates/s over three one-second runs.

| Commands per pipeline | Before buffering | Buffered, 1 ms |
|---:|---:|---:|
| 256 | 56,608 | 53,037 |
| 4,096 | 127,845 | 108,807 |

These rates include the client, primary and replica. They do not isolate the cost of applying writes to storage.

### Running the benchmarks

Run from the project directory. The first command builds the NIFs in release mode.

```sh
mix do compile --force + run benchmark/point_reads.exs
OPS=30000 mix run benchmark/writes.exs
READERS=0,32 mix run benchmark/staged_writes.exs
WRITE_DB=1 READERS=8,32 MODES=async_tx,publish mix run benchmark/staged_writes.exs
for wc in false true; do
  env ETS_WRITE_CONCURRENCY="$wc" GROUPS=1000 ROWS=100 READERS=1,8,32 \
    CASES=nested KINDS=set LOADS=hot,hot+writer MS=500 \
    mix run benchmark/concurrent_matches.exs
done
```

The [read benchmark](benchmark/point_reads.exs) reports one run at a time. Use the `standalone` rows for the comparison above. The [write benchmark](benchmark/writes.exs) reports the median of five runs. Set `BATCH` to change the batch size in either benchmark.

The [buffered write benchmark](benchmark/staged_writes.exs) checks the final counter after every run. Set `INTERVAL` to change the commit interval. Set `PORT` to include a local test Redis primary and `PIPELINE` to set the number of commands per pipeline. The benchmark writes temporary keys there.

For replication, see [read latency compared with a local Valkey replica and a direct connection to the primary](doc/about.md#measurements).

## Project name

The project name is a diacritic-less form of the Lithuanian word "veidrodėlis", meaning "a small/pocket mirror."

## License

[Apache 2.0](LICENSE)
