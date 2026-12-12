[![CI](https://github.com/savonarola/veidrodelis/actions/workflows/ci.yml/badge.svg)](https://github.com/savonarola/veidrodelis/actions/workflows/ci.yml)
[![Hex.pm Version](https://img.shields.io/hexpm/v/veidrodelis)](https://hex.pm/packages/veidrodelis)
[![Hex Docs](https://img.shields.io/badge/hex-docs-lightgreen.svg)](https://hexdocs.pm/veidrodelis/)
[![Coveralls](https://img.shields.io/coverallsCoverage/github/savonarola/veidrodelis)
](https://coveralls.io/github/savonarola/veidrodelis?branch=main)


# Veidrodelis

**In-process storage with optional Valkey/Redis replication**

Veidrodelis can run as a writable local store or connect to Valkey or Redis as a replica and build a local, read-only projection inside your Erlang/Elixir node.

This allows to implement patterns with frequent reads and less frequent writes efficiently. Write commands are issued to the remote Valkey/Redis instance via a standard client like Redix, while reads are served from the local projection with little latency.

A live demo is available at [https://veidrodelis-demo.rubybox.dev](https://veidrodelis-demo.rubybox.dev).

Tested servers include Valkey 9.1 and 9.2 and Redis 7.2. The parser rejects Redis RDB versions above 12. It loads hash fields from snapshots without their field TTLs. The primary sends `HDEL` when a field expires, so the projection removes it when it receives that command.

## Architecture

### When to use Veidrodelis

Use Veidrodelis when the data lives in Redis or Valkey, changes moderately often, and many nodes read it very often. Each node keeps a full copy and reads it in-process, like ETS. Reads may lag a little behind writes. A writer can wait until its own write is visible locally.

See [the comparison with other options](doc/about.md#when-to-use-veidrodelis).

<img src="doc/veidrodelis.png" alt="Architecture" width="70%">

## General Idea

Veidrodelis implements the Valkey/Redis replication protocol to receive all write operations happening on a Valkey/Redis instance. It builds and maintains a local, in-memory projection of the data using high-performance NIF-based storage.

1. Veidrodelis connects to Valkey/Redis as a replica.
2. Valkey/Redis sends the full dataset (RDB) snapshot to the replica, which is parsed and stored into the local projection.
3. Valkey/Redis sends the streaming updates to the replica, which are parsed and applied to the local projection in real-time.
4. In-process clients can read the data from the local projection with little latency.

## Installation

**TLS change:** Direct replication connections now verify the server certificate and hostname by default using the system trust store. For a private CA, pass `ssl: true, ssl_opts: [cacertfile: "/path/to/ca.pem"]`. To retain the previous behaviour, explicitly set `ssl_opts: [verify: :verify_none]`. Redix connections used for Sentinel discovery use Redix TLS defaults, including peer verification; configure their trust roots through `:socket_opts`.

Add to your `mix.exs`:

```elixir
def deps do
  [
    {:veidrodelis, "~> 0.1.10"},
    # Optional, for Sentinel support.
    # Also, some regular Valkey/Redis client is needed if writes are needed.
    {:redix, "~> 1.5"}
  ]
end
```

## Usage

### Standalone storage

Create a store and share its handle with processes on the same node. The store
uses binary keys and values. It lasts until the VM collects the last reference.

```elixir
alias Veidrodelis, as: V
{:ok, store} = V.standalone_storage()
{:ok, true} = V.setnx(store, 0, "counter", "0")
{:ok, 1} = V.incr(store, 0, "counter")

{:ok, [{:ok, 1}, {:ok, 1}]} = V.write_tx(store, 0, [
  {:hset, "user:1", "name", "Alice"},
  {:zadd, "ranking", [{100, "user:1"}]}
])

{:ok, script} = V.lua_load(store, """
if ts.get('counter') == '1' then return ts.incr('counter') end
""")
{:ok, 2} = V.write_tx(store, 0, script)
{:ok, "2"} = V.get(store, 0, "counter")
```

Use any write below directly, in a command list or through Lua `ts` functions.
Each batch or script holds one exclusive lock. A command error does not stop a
batch. A script error stops the script. Earlier changes persist in both cases.
Reads use the same API as replicas.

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
remove them explicitly. [Expiration commands](#handling-expirations) are
unavailable in standalone stores. `msetex` takes only key-value
pairs. `hsetex` takes a key, a condition (`:nx`, `:xx` or `nil`) and field-value
pairs. `unlink` uses the same local deletion as `del`. Pops return immediately.

Pass the function arguments after the database in each command tuple. Lua
uses arrays for tuples and lists, and strings for option atoms. For example,
`{:lmove, "in", "out", :right, :left}` corresponds to
`ts.lmove('in', 'out', 'right', 'left')`. In `hgetdel` and `bitfield` results,
Lua uses `false` for missing entries to preserve array positions.

To replace a dataset atomically, write to an inactive database first:

```elixir
{:ok, true} = V.mset(store, 1, [{"name", "Alice"}, {"rank", "3"}])
{:ok, true} = V.swapdb(store, 0, 1)
{:ok, true} = V.flushdb(store, 1)
```

To swap and clear under one lock, use
`V.write_tx(store, 1, [{:swapdb, 0}, {:flushdb}])`. The selected database
remains 1 after the swap. `flushall` clears every database.

Run `mix do compile --force + run benchmark/writes.exs` to compare local writes
with ETS using the release build. Set `BATCH` to change the number of updates
per transaction.

### Replication example

The most basic setup: connect Veidrodelis for reads, Redix for writes.

```elixir
# Start Veidrodelis for reads
{:ok, vdr} = Veidrodelis.start_link(
  id: :my_vdr_id,
  host: "localhost",
  port: 6379
)

# Start Redix for writes
{:ok, rdx} = Redix.start_link(
  host: "localhost",
  port: 6379
)

# Write via Redix
Redix.command!(rdx, ["SET", "user:123:name", "Alice"])
Redix.command!(rdx, ["HSET", "user:123:profile", "age", "30", "city", "NYC"])

# Wait a moment for replication
Process.sleep(100)

# Read via Veidrodelis (from local projection)
{:ok, name} = Veidrodelis.get(:my_vdr_id, 0, "user:123:name")
# => {:ok, "Alice"}

{:ok, age} = Veidrodelis.hget(:my_vdr_id, 0, "user:123:profile", "age")
# => {:ok, "30"}

Redix.command!(rdx, ["LPUSH", "events", "login", "purchase", "logout"])
{:ok, events} = Veidrodelis.lrange(:my_vdr_id, 0, "events", 0, -1)
# => {:ok, ["logout", "purchase", "login"]}

# Clean up
Veidrodelis.stop(vdr)
Redix.stop(rdx)
```

> [!TIP]
> We use `sleep` for simplicity in this example. You may use watches to wait for the data to be replicated.
> See documentation for more details: https://hexdocs.pm/veidrodelis/about.html#7-watches-for-sync-writes

### Supported data types

Veidrodelis supports replication of [string](doc/string-write.md), [hash](doc/hash-write.md), [list](doc/list-write.md), [set](doc/set-write.md), [sorted set](doc/sorted-set-write.md) data types and almost all commands over these data types.

#### Unsupported Write Commands

Unsupported write commands are:

- `SORT … STORE`
- `RESTORE`
- `PFADD`, `PFMERGE`, and `PFCOUNT` when it updates the cached cardinality
- `GEOSEARCHSTORE` and `GEORADIUS … STORE`

and all the commands that are not related to string, hash, list, set, sorted set data types. Stream commands are ignored. `GEOADD` replicates as `ZADD`. The list was checked on Redis 7.2 and Valkey 9.2.

By default, an unsupported or failed replicated write forces a full resync (`on_write_error: :resync`). Reads return `{:error, :diverged}` until the replacement snapshot is ready, and `get_replication_state/1` returns `:diverged`. Repeated resyncs back off up to `max_reconnect_delay_ms`. The delay resets after streaming has run for `max_reconnect_delay_ms`. `on_write_error: :log` logs write failures and keeps serving reads. Use it only if stale or incomplete reads are acceptable.

The `[:veidrodelis, :divergence]` telemetry event reports `%{count: 1}` with `:db`, `:command` (name), `:keys` (known keys), `:reason` and `:resync_delay_ms` (`nil` for `on_write_error: :log`). A transaction that exceeds `transaction_limit` reports `reason: :transaction_limit`. Logs and events omit command values.

> [!TIP]
> To prevent unexpected behavior, it is recommended to configure Valkey/Redis ACLs to deny unsupported write commands.
> See [doc/acl.txt](doc/acl.txt) for sample ACL configuration. Another option is to rename the unsupported commands to some obscure names to avoid them being used by accident.


> [!WARNING]
> Some write commands (namely, `ZREMRANGEBYLEX`) are declared to produce undefined behavior if applied to wrong data.
> Obviously, we cannot replicate undefined behavior (in Valkey/Redis the correctness of replication is achieved by running exactly the same code on the replica).
> So, one should either manually control the correctness of the data when using these commands or just disable them with renaming or ACLs.

### Read Operations

The following read operations are supported on the local projection:

**String:** `get`

**List:** `llen`, `lrange`

**Set:** `smembers`, `scard`, `sismember`, `smismember`, `srandmember`, `sunion`, `sinter`, `sdiff`, `sintercard`, `sfirst`, `slast`, `snext`, `sprev`

**Hash:** `hget`, `hmget`, `hgetall`, `hkeys`, `hvals`, `hlen`, `hexists`, `hstrlen`, `hrandfield`, `hfirst`, `hlast`, `hnext`, `hprev`

**Sorted Set:** `zscore`, `zcard`, `zrange`, `zrangebyscore`, `zrank`, `zrevrank`, `zcount`, `zfirst`, `zlast`, `znext`, `zprev`

> [!NOTE]
> These operations resemble the Valkey/Redis commands for better intuition, but they are not exactly the same. E.g. Xfirst/Xlast/Xnext/Xprev commands do not present in Valkey/Redis.

Negative counts for `hrandfield` and `srandmember` request samples with replacement. A request for more than one million entries returns an error.

### Transactions

Veidrodelis buffers writes between `MULTI` and `EXEC` in the replication stream and applies them under one storage lock. The server also uses these boundaries for multi-write scripts and functions. Watches receive updates after commit.

**Migration:** The previous transaction marker is now an ordinary key. Use a server transaction or script to group writes.

```elixir
Redix.pipeline!(rdx,[
  ["MULTI"],
  ["SET", "account:123:balance", "1000"],
  ["SET", "account:456:balance", "2000"],
  ["SET", "transfer:789:amount", "100"],
  ["EXEC"]
])
```

`transaction_limit` defaults to 100,000 buffered commands. If a transaction exceeds the limit, the replica drops the buffer and requests a new snapshot. Reads return `{:error, :diverged}` until the replacement snapshot is ready. See [Unsupported Write Commands](#unsupported-write-commands) for failed writes. Ordinary reconnects keep serving the previous snapshot.

### Read Transactions

Simple read transactions (atomic reads of multiple keys) may be performed using the `read_tx/3` function.

```elixir
# Atomic read of multiple keys
{:ok, results} = Veidrodelis.read_tx(:my_vdr_id, 0, [
  {:get, "user:123:name"},
  {:hget, "user:123:profile", "age"},
  {:llen, "user:123:events"},
  {:zcard, "user:123:scores"}
])

# Results is a list of individual command results
[{:ok, "Alice"}, {:ok, "30"}, {:ok, 5}, {:ok, 10}] = results
```

The operations supported by the `read_tx/3` function are the same as the direct read operations supported by the `Veidrodelis` module. `Veidrodelis.hget("hash", "field")` corresponds to `{:hget, "hash", "field"}` and so on.

### Read Transactions via Lua

For more complex read logic, use Lua scripts with atomic execution:

```elixir
# Simple Lua script
script = """
local name = ts.get('user:123:name')
local age = ts.hget('user:123:profile', 'age')
return {name, age}
"""

{:ok, ["Alice", "30"]} = Veidrodelis.read_tx(:my_vdr_id, 0, script)

# More complex: key indirection
# Impossible to do with list-based transactions
script = """
local owner_id = ts.get('item:456')
return ts.hget('user:' .. owner_id, 'name')
"""

{:ok, owner_name} = Veidrodelis.read_tx(:my_vdr_id, 0, script)
```

> [!NOTE]
> Transactions via Lua scripts are needed only if data schema has some kind of key indirection, i.e. we read keys that are
> derived from previously read values.

Example of iteration over a sorted set:

```elixir
script = """
local timeline = {}
local batch_size = 10
local batch = ts.zfirst('leaderboard', batch_size)

while #batch > 0 do
  for i = 1, #batch do
    local item = batch[i]
    local score = item[1]
    local member = item[2]
    table.insert(timeline, {member, score})
  end

  local last_member = batch[#batch][2]
  batch = ts.znext('leaderboard', last_member, batch_size)
end
return timeline
"""

{:ok, leaderboard} = Veidrodelis.read_tx(:my_vdr_id, 0, script)
```

> [!NOTE]
> Simple collecting all members is mostly useless, since using zrange is much more efficient.
> Using Xfirst/Xlast/Xnext/Xprev is needed only if iteration requires some additional logic.

The operations supported in read Lua scripts are the same as the direct read operations supported by the `Veidrodelis` module. `Veidrodelis.hget("hash", "field")` corresponds to Lua's `ts.hget('hash', 'field')` and so on.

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

### Key Watches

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
- The `command` field for `%Update{}` event contains the raw Valkey/Redis command (e.g., `["SET", "key", "value"]`) that modified the key.

### Reconnection and Projection Caching

Veidrodelis handles disconnections from Valkey/Redis gracefully with automatic reconnection and intelligent projection caching.

When Veidrodelis detects a disconnection from Valkey/Redis, it does not became unavailable. Instead, it continues to serve reads using the latest data before the disconnection. When the reconnection is successful, Veidrodelis starts building a new projection, still serving reads from the old one. When the new projection is ready, Veidrodelis atomically switches to the new projection, replacing the old one.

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

# Reads work normally
{:ok, value} = Veidrodelis.get(:my_vdr_id, 0, "mykey")

# >>> Valkey/Redis goes down <<<
# Veidrodelis detects disconnection, keeps serving reads from cached projection

{:ok, value} = Veidrodelis.get(:my_vdr_id, 0, "mykey")
# Still works! Uses cached projection

# >>> Valkey/Redis comes back up <<<
# Veidrodelis automatically reconnects, starts building new projection
# Meanwhile, reads still served from cached projection

# >>> New projection ready <<<
# Atomic switch: new projection replaces old one
# Application sees no downtime

{:ok, new_value} = Veidrodelis.get(:my_vdr_id, 0, "mykey")
# Now reading from fresh, up-to-date projection
```

To know out the current replication state, one may use the `get_replication_state/1` function.

```elixir
state = Veidrodelis.get_replication_state(:vdr_id)
```

Possible states are: `:init`, `:ping`, `:auth`, `:replconf_listening_port`, `:replconf_capa`, `:psync`, `:rdb_transfer` (transient initial states) and `:streaming` final state when the projection is fully built and the replication is in progress.

### Handling Expirations

**Replicas** ignore expiration metadata such as `PEXPIREAT`, `PERSIST`,
`HPEXPIREAT` and `HPERSIST`. Redis or Valkey decides when a key or hash field
expires. The replica removes it when the primary sends `DEL` or `HDEL`.
While disconnected, the local projection can retain expired data until it
resynchronizes.

**Standalone stores** have no expiration timer. The Elixir and Lua APIs omit
expiration commands. If a `write_tx/3` command list includes one, that entry
returns `{:error, reason}` and the remaining commands still run.

### Sentinel Support

To improve availability of data stored in Valkey/Redis, often Sentinels are used to monitor the primary and replica servers and promote a replica to a primary in case of failures.

Veidrodelis supports Sentinel-based setups and may discover a server for connection through Sentinels.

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

You may choose to connect to the current primary or to a replica.

Forcing connecting to a replica is useful when there are many Veidrodelis instances and we want to reduce the load on the primary. Instead of having all the instances connected to the primary, we may have a few Valkey/Redis replicas connected to the primary instead, and few Veidrodelisinstances connected to each replica.

Connecting to the primary:

<img src="doc/primary-only.png" alt="Sentinel Primary" width="50%">

Connecting to the replicas:

<img src="doc/primary-replicas.png" alt="Sentinel Primary and Replica" width="50%">

## Project name

The project name is a diacritic-less form of the Lithuanian word "veidrodėlis", meaning "a small/pocket mirror."

## License

[Apache 2.0](LICENSE)
