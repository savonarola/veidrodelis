# Veidrodelis

Veidrodelis provides Redis-like data structures (strings, hashes, lists, sets and sorted sets) inside the Erlang virtual machine (BEAM).

Use `Veidrodelis.standalone_storage/0` for data local to one BEAM VM. If several VMs need a local copy of data stored in Valkey, start a replica in each VM with `Veidrodelis.start_link/1`. Both use the same read functions.

Veidrodelis works best with many readers and a few producers that can batch writes. Prefer ETS when most operations access independent keys or each write needs a fast synchronous reply. Veidrodelis can simplify applications that maintain several indexes or need to read multiple keys atomically.

## Standalone storage

Suppose we want to look up a player's score by id and also find the ten highest scores. With ETS we would need to scan the table or maintain a second index. A sorted set already supports both operations:

```elixir
alias Veidrodelis, as: V

{:ok, store} = V.standalone_storage()
{:ok, 2} = V.zadd(store, 0, "scores", [{100, "alice"}, {120, "bob"}])
{:ok, 130.0} = V.zincrby(store, 0, "scores", 30, "alice")
{:ok, 130.0} = V.zscore(store, 0, "scores", "alice")
{:ok, highest_scores} = V.zrange(store, 0, "scores", -10, -1)
top_ten = Enum.reverse(highest_scores)
```

The second argument is the database number. You can pass the handle to other Elixir processes in the same BEAM VM. Two VMs on the same host cannot share a standalone store. The VM releases the store when it collects the last reference. The data does not survive a VM restart.

Use `Veidrodelis.write_tx/3` to update several keys together:

```elixir
{:ok, [{:ok, 1}, {:ok, 1}]} = V.write_tx(store, 0, [
  {:hset, "names", "carol", "Carol"},
  {:zadd, "scores", [{0, "carol"}]}
])
```

If a write depends on an earlier read, pass a Lua script instead of a command list. Readers cannot observe partial changes in the affected databases. An error stops a script but does not stop a command list. Earlier writes remain in the store in either case.

### Write visibility and completion

Each store has one queue and one committer. Readers take a shared lock on their selected database. The committer detaches the pending batch, identifies the databases it touches and locks them exclusively in ascending database order. It applies the writes in submission order before releasing any database lock. New submissions enter the next batch.

A long read can delay a commit that needs the same database. Later writes wait behind that commit, even if they target another database. Reads on unrelated databases can continue. `FLUSHDB` locks its database. `MOVE`, cross-database `COPY` and `SWAPDB` lock both databases. `FLUSHALL` and Lua writes lock every database because a script can choose its targets at runtime. Lua reads lock the selected database. Scripts share one Lua VM per store.

For example, build a replacement hash in database 1 while readers use database 0. Publish the completed hash with `V.move(store, 1, "prices", 0, true)`. Only the batch containing the move needs database 0 if all earlier batches wrote exclusively to database 1. Use one `read_tx/3` to read several fields consistently across a possible replacement.

Synchronous calls such as `V.incr/3` wait for the result. If later writes do not depend on earlier results, submit them asynchronously:

```elixir
{:ok, first} = V.write_async(store, 0, {:set, "visits", "0"})
{:ok, last} = V.write_async(store, 0, {:incr, "visits"})
:ok = V.await(last)
{:ok, true} = V.result(first)
{:ok, 1} = V.result(last)
```

Each ticket identifies a position in the store's write order, called an epoch. Waiting for the last ticket covers all earlier epochs in that store. An earlier command may have failed. Keep its ticket if you need to check the result. `V.result/1` returns `:pending` until completion. `V.committed?/1` checks completion alone. Dropping a ticket does not cancel the write.

Separate submissions can become visible in separate commits. Use `V.write_tx_async/3` for a command list or Lua script that must run as one transaction.

The first pending write starts a timer. `commit_interval` defaults to 1 ms. Set it to `0` to schedule a commit immediately. Scheduling and lock waits can extend the delay. The queue triggers a commit at 4,096 commands. When the next request does not fit, submission waits for space. A larger transaction runs alone. A script counts as one command regardless of how much work it performs.

Run `mix do compile --force + run benchmark/writes.exs` to compare synchronous writes with ETS at `commit_interval: 0`. Run `mix run benchmark/staged_writes.exs` to measure completed updates and read latency with concurrent readers.

## Replication

### When to use Veidrodelis

Consider a replica when:

- the data lives in a Valkey primary;
- the data changes moderately often;
- many nodes read it very often and need each read to be fast;
- reads may lag a little behind writes. A writer that needs its own write can wait until it is visible locally (see [Watches for sync writes](#7-watches-for-sync-writes)).

Each node keeps a full copy and reads it in-process, like ETS.

| Option | Read time | Data on the node | Reads can be stale |
| --- | --- | --- | --- |
| Redix to the primary | 41 µs + network | none | no |
| Local Valkey replica, Unix socket | 20 µs | all | yes, by replication lag |
| Client-side caching (`CLIENT TRACKING`) | local on hit, network on miss | keys read before | briefly, until invalidation |
| ETS or Cachex with TTL | local on hit, network on miss | keys read before | up to the TTL |
| ETS updated through pub/sub | local | all, loaded by your code | yes; lost messages leave wrong values |
| `:persistent_term` | local | all, loaded by your code | yes; each update triggers a global GC |
| **Veidrodelis** | **local** | **all** | **yes, by replication lag** |

Avoid replication when:

- the data does not fit in each node twice (a full resync holds two copies);
- requests read only a small part of a large dataset. Use client-side caching instead;
- the data is sharded across a Valkey cluster or the service blocks `SYNC`/`PSYNC`.

### Measurements

Compare Redix and Veidrodelis reads on your own hardware:
`mix run benchmark/read_latency.exs HOST PORT LOCAL_REPLICA_SOCKET STRING_KEY`.
Use an existing, stable string in database 0. The script reports p50 and p99 for 10,000 sequential reads and checks each result.

Results on one Linux host with Valkey 9.2.1 in Docker:

| Read | p50 | p99 |
| --- | --- | --- |
| Redix over TCP to Valkey on the same host | 41 µs | 84 µs |
| Redix over a Unix socket to a local Valkey replica | 20 µs | 41 µs |
| `Veidrodelis.get/3` | 1 µs | 3 µs |

The TCP numbers do not include a network hop between hosts.

Run `mix do compile --force + run benchmark/point_reads.exs` in the development
environment to compare local reads by ID and handle with ETS. Set `READERS=1,4,8`,
`KEYS=100000`, `FIELDS=32`, `BYTES=16`, `BATCH=8` and `COMMAND=get` to change the
workload. Use `COMMAND=hget` or `COMMAND=mixed` for other command lists.
Set `HIT_PERCENT=50` to include misses. Set `SAMPLES=10000` to measure
single-reader p50 and p99 separately. These samples include clock overhead.
The benchmark reports elapsed nanoseconds divided by the total number of calls
across all readers. A list counts as one call. The ETS loop does not provide
an atomic snapshot across keys.

### Consistency and deployment limits

Veidrodelis uses the Redis replication protocol. On Valkey 9.2 and later, it replicates `MOVE key db REPLACE`, including overwriting an existing key in the destination database. It also projects writes from `DELEX`, `INCREX`, and `SET … IFNE`. If you use a write-command ACL allowlist, add `+delex` and `+increx` on Valkey servers that support them.

Replication preserves the write order on a node. Different nodes can observe different offsets at the same moment. A full snapshot from a lagging upstream replica can move the visible state backwards. Allow memory for both the old and new datasets during a full resync.

Each connection counts as a replica for `WAIT` and `min-replicas-to-write`. Acknowledgement does not imply durable storage. Many simultaneous restarts can trigger snapshot forks and large full-sync transfers. Size the primary's `client-output-buffer-limit replica` for the expected backlog.

### 1. Simple read/write

```elixir
# On node A
{:ok, vdr} = Veidrodelis.start_link(id: :myid, host: "localhost", port: 6379)

# On node B, maybe different from node A or maybe the same
{:ok, rdx} = Redix.start_link(host: "localhost", port: 6379)
Redix.command!(rdx, ["SET", "user:123:name", "Alice"])

Process.sleep(100)
# On node A, the change is eventually replicated to the local projection.
# No network involved while reading.
{:ok, "Alice"} = Veidrodelis.get(:myid, 0, "user:123:name")

Veidrodelis.stop(vdr)
Redix.stop(rdx)
```

### 2. Sentinel-aware replica

```elixir
{:ok, vdr} =
  Veidrodelis.start_link(
    id: :myid,
    sentinel: [
      sentinels: [[host: "sentinel1", port: 26379], [host: "sentinel2", port: 26379]],
      group: "mymaster",
      role: :primary
    ]
  )
```

The `:sentinel` option (see `Veidrodelis.start_link/1` for every supported sub-option) allows to
discover and connect to the current primary or replica server.

### 3. Transactional writes

Valkey wraps multi-write transactions, scripts and functions in `MULTI` and `EXEC` in the replication stream. Veidrodelis collects the writes until `EXEC` and queues them as one indivisible transaction. An open transaction stays buffered across a partial resynchronization.

The replica process commits live writes on the same `commit_interval` schedule. It flushes pending writes before changing watches, answering an explicit ACK request or reconnecting. Watchers receive updates after commit. Snapshot loading and streams with custom command filters apply batches synchronously.

An ACK reports the stream position the replica can resume from. Periodic ACKs exclude pending commits. The replica can acknowledge commands in an open `MULTI` because it keeps the transaction buffer across partial resynchronization. Those commands remain invisible until the transaction commits.

Single writes need no wrapper. Valkey also omits a wrapper for writes from directly invoked commands marked `CMD_TOUCHES_ARBITRARY_KEYS` (`SCAN` and `RANDOMKEY` in Valkey 9). Expiry and eviction can propagate individual deletions outside a client transaction.

```elixir
Redix.pipeline!(rdx, [
    ["MULTI"],
    ["SET", "tx:from", "100"],
    ["SET", "tx:to", "200"],
    ["EXEC"]
])
```

If a replicated write fails or the transaction buffer exceeds its limit, the default policy requests a new snapshot. Reads return `{:error, :diverged}` until the snapshot is ready. Set `on_write_error: :log` to continue serving data after write failures.

### 4. Transactional read (lists)

For frequent reads, acquire a local handle once. Pass it to read functions
instead of the instance ID to skip the ETS registry lookup.

```elixir
{:ok, handle} = Veidrodelis.handle(:myid)
{:ok, status} = Veidrodelis.get(handle, 0, "status")
{:ok, name} = Veidrodelis.hget(handle, 0, "user", "name")
{:ok, results} = Veidrodelis.read_tx(handle, 0, [{:get, "status"}, {:hlen, "user"}])
```

Elixir processes in the same BEAM VM can share a handle. It follows snapshot swaps and
new projections registered under the same ID. Reads return `{:error, :not_connected}`
while the ID has no owner and `{:error, :not_ready}` before the first snapshot.
During a normal full resync, reads continue to use the previous snapshot.
After divergence, reads return `{:error, :diverged}` until recovery.
Acquire a new handle if the registry itself restarts.

Use `Veidrodelis.read_tx/3` with a list of operations to observe multiple keys atomically.

```elixir
{:ok, results} =
  Veidrodelis.read_tx(:myid, 0, [
    {:lrange, "events", 0, -1},
    {:llen, "events"},
    {:get, "status"}
  ])

# [{:ok, [...]}, {:ok, length}, {:ok, "ok"}] = results
```

Every command in the list sees the same snapshot, so the length will always match the returned list even if writers continue racing.

### 5. Transactional read (Lua)

Lua scripts can orchestrate richer logic while still reading from a consistent snapshot.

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

{:ok, history} = Veidrodelis.read_tx(:myid, 0, script)
```

Normally, lua scripts are needed only if data schema has some kind of key indirection, i.e. we read keys that are
derived from previously read values:
```elixir
script = """
local owner_id = ts.get('item:456:owner_id')
return ts.hget('user:' .. owner_id, 'name')
"""
```

Use `Veidrodelis.lua_load/2` to compile source once. Pass the returned opaque resource to `read_tx/3` on the same node. Recompile from source after a restart.

### 6. Watches

Watches notify your process about every write that touches a key. They survive reconnections and are cleaned up when the watcher exits.

```elixir
ref = make_ref()
:ok = Veidrodelis.watch(:myid, 0, "user:123:name", ref)

Redix.command!(rdx, ["SET", "user:123:name", "Bob"])

assert_receive {^ref, %Vdr.WatchEvent.Update{command: {:set, "user:123:name", _}}}, 2000

:ok = Veidrodelis.unwatch(:myid, 0, "user:123:name")
```

### 7. Watches for sync writes

Use a watch to wait until a write to Valkey is visible locally.

```elixir

# helper function
  def wait_min_version(vdr_id, ref, key, min_version) do
    receive do
      {^ref, _command} ->
        {:ok, version} = Veidrodelis.get(vdr_id, 0, key)
        if String.to_integer(version) >= min_version do
          :ok
        else
          wait_min_version(vdr_id, ref, key, min_version)
        end
      after
        1000 -> {:error, :timeout}
    end
  end

#...

# We want to issue an `LPUSH` command to Valkey
# and block until the command is replicated to the local Veidrodelis instance.
# Here is a way to do it.

# 1. Watch the key
ref = make_ref()
:ok = Veidrodelis.watch(vdr_id(), 0, "events_version", ref)

# 2. Issue the command in a multi transaction together with version increment
["OK", "QUEUED", "QUEUED", [_, version]] = Redix.pipeline!(rdx, [
  ["MULTI"],
  ["LPUSH", "events", "myevent"],
  ["INCR", "events_version"],
  ["EXEC"],
])

# 3. Wait for the version to be incremented locally
:ok = wait_min_version(vdr_id(), ref, "events_version", version)

# 4. Here we are sure that `["LPUSH", "events", "myevent"]` is replicated to the local Veidrodelis instance.
end
```
