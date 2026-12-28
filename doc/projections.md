# Local projections

Suppose each request needs the name of a product. Keep one local entry per product ID. A request can then call `Veidrodelis.get(:products, 0, "42")` even when the source is temporarily unavailable.

Each projection follows one source and holds its own data in memory. Start one per BEAM VM that serves reads. Budget for two copies during a rebuild. A process restart loses both the data and the callback state.

## Startup and reads

Give each projection a unique ID. Use the ID as the first argument to read functions. For frequent reads, get a handle once with `Veidrodelis.handle/1`. It follows replacements under the same ID.

```elixir
children = [
  {Veidrodelis, id: :products, backend: {:redis, [host: "catalog", port: 6379]}},
  {Veidrodelis, id: :devices, backend: {:mqtt, [
    host: "broker", topic_filter: "devices/+/state", callback_module: DeviceState
  ]}}
]

Supervisor.start_link(children, strategy: :one_for_one)
```

`start_link/1` returns before synchronization finishes. `Veidrodelis.backend/1`, `status/1` and `ready?/1` accept an ID or the returned PID. A PID always refers to that process. An unknown ID or stopped PID returns `{:error, :not_found}` from the first two functions and `false` from `ready?/1`.

| Status | What a reader sees |
| --- | --- |
| `:initializing` | Reads return `{:error, :not_ready}`. |
| `:ready` | Reads use the published store. It may lag behind the source. |
| `:diverged` | Reads return `{:error, :diverged}` until a replacement is ready. |

Use the read result to handle races. A disconnect can leave the last good store readable. Check the backend diagnostics separately for source progress. Calling a different backend's diagnostics returns `{:error, :wrong_backend}`.

Kafka, MQTT and PostgreSQL diagnostics return `{:ok, details}` or `{:error, reason}`. For example:

```elixir
{:ok, %{phase: phase}} = Veidrodelis.Kafka.status(:products)
{:ok, offsets} = Veidrodelis.Kafka.get_offsets(:products)
```

An unknown ID returns `{:error, :not_found}`. The existing Redis protocol queries raise for an unknown replica.

## Mapping records

Redis and Valkey already send storage commands. For the other sources, supply `:callback_module` and optionally `:callback_opts`. Veidrodelis calls `init(options)` for each fresh store. Return `{:ok, state}` to keep it private or `{:ready, state}` to expose it immediately.

Callbacks run in order, one at a time per projection. `handle_record(record, status, state)` receives the status of the store being built and the previous callback's state. During a rebuild this can be `:initializing` while readers still see the previous store.

- `{:ok, operations, next_state}` keeps the current status.
- `{:ready, operations, next_state}` publishes the store after the writes commit. It stays ready.
- `{:error, reason}` stops processing and invalidates the view.

Each operation is `{database_number, command}`. Return `[]` to skip writes. One callback can update several keys together. A failed write can leave earlier writes in memory, so the projection blocks reads from a failed store. Keep callbacks free of external side effects. A rebuild can process the same input again.

Keep `:commit_interval`, `:lua_instruction_limit`, `:lua_memory_limit`, `:reconnect`, `:reconnect_delay_ms` and `:max_reconnect_delay_ms` at the top level. Set `commit_interval: 0` for synchronous writes. With buffering enabled, Kafka flushes each fetch and PostgreSQL flushes each transaction. MQTT collects up to 256 messages for at most the interval in milliseconds.

## Kafka

Add `{:kafka_ex, "~> 1.2.0"}`. If you only use KafkaEx for projections, set `config :kafka_ex, disable_default_worker: true` in your application's configuration. Each projection starts its own client.

```elixir
defmodule ProductNames do
  @behaviour Vdr.Kafka.Projection
  def init(_), do: {:ok, 0}

  def handle_record(record, _status, count) do
    {:ok, [{0, {:set, record.key, record.value}}], count + 1}
  end

  def handle_tombstone(record, _status, count) do
    {:ok, [{0, {:del, [record.key]}}], count + 1}
  end
end

Veidrodelis.start_link(id: :products, backend: {:kafka, [
  brokers: [{"kafka", 9092}], topic: "product-names", callback_module: ProductNames
]})
```

Compaction is optional. A rebuild starts at the earliest retained offset in each partition. Keep each key on a stable partition and retain enough records to rebuild the view from scratch.

For example, `ProductNames` needs only the latest value for each live key, so a compacted topic works well. If the projection sums individual changes, use an uncompacted topic and retain every change needed to reconstruct the total.

Only a null value calls `handle_tombstone/3`. An empty binary is a value. A null key stops consumption. `Vdr.Kafka.Record` also carries the topic, partition, offset, timestamp and ordered headers.

Every instance reads every partition. Order holds within a partition. The client captures an exclusive end offset for each partition at startup. Once all targets have been reached, `handle_replay_end(status, state)` defaults to `{:ready, [], state}`. Implement it to defer publication or write a summary. Compaction can remove older records during replay. Use the targets to measure progress and build the view from current values. Counts of records processed can differ between replays.

`Veidrodelis.Kafka.status/1` shows targets, next applied offsets and lag. Reconnects reuse in-memory offsets when safe. Set `:delete_retention_ms` to the topic's tombstone retention (default 86,400,000). Replay and recovery must finish within that window. Use nontransactional producers. A fetch reporting aborted transactions stops consumption and retries. Fetches request `:max_bytes` (default 1 MiB); Kafka can return a larger first batch. `:poll_interval` defaults to 50 ms. Pass KafkaEx `:auth`, `:use_ssl` and `:ssl_options` for secured brokers.

## MQTT

Add `{:emqtt, "~> 1.16"}`. The projection uses TCP or TLS. To skip the native QUIC build with emqtt 1.16.2, set `BUILD_WITHOUT_QUIC=1` when compiling dependencies and add `{:quicer, "0.2.15", override: true, compile: false, app: false, runtime: false}` to the application's dependencies. Hex lists `quicer` as mandatory even when emqtt disables QUIC. Only use the override if no other dependency needs QUIC.

This example serves an empty store immediately. It stores empty payloads too.

```elixir
defmodule DeviceState do
  @behaviour Vdr.MQTT.Projection
  def init(_), do: {:ready, nil}

  def handle_record(message, _status, state) do
    {:ok, [{0, {:set, message.topic, message.payload}}], state}
  end
end

Veidrodelis.start_link(id: :devices, backend: {:mqtt, [
  host: "broker", topic_filter: "devices/+/state", qos: 1,
  clientid: "devices-1", callback_module: DeviceState
]})
```

Choose a distinct client ID per instance. `Veidrodelis.MQTT.get_connection_state/1` reports the subscription and granted QoS. `Vdr.MQTT.Record` includes the topic, payload, QoS, retain flag, duplicate flag and properties. To wait for an application marker, return `{:ok, state}` from `init/1` and `{:ready, [], state}` when the marker arrives.

MQTT 5 supports `:username`, `:password`, `:ssl`, `:ssl_opts`, `:clean_start` and connection `:properties`. For an EMQX stream, set `topic_filter: "$stream/device_state"` and `user_properties: [{"stream-offset", "earliest"}]` on the subscription. The application still decides when the view is ready.

Reconnects preserve local state and resubscribe. QoS 1 and 2 final acknowledgements follow local commit. Allow for duplicates, lost sessions and missed messages. QoS 0 has no acknowledgement or receive limit. After a callback or storage failure, MQTT stays diverged. Restore the source data and restart the projection. An ordinary subscription alone cannot reconstruct past messages.

## PostgreSQL

Add `{:postgrex, "~> 0.23.1"}`. Use PostgreSQL 15 or later with `wal_level = logical`, a replication login with `SELECT` access and a free replication slot per instance. Create a publication for ordinary tables with all columns and all change types:

```sql
CREATE TABLE products (id bigint PRIMARY KEY, name varchar(100) NOT NULL);
CREATE PUBLICATION catalog FOR TABLE products;
```

```elixir
defmodule Catalog do
  @behaviour Vdr.Postgres.Projection
  def init(_), do: {:ok, nil}

  def handle_record(%{op: :truncate}, _, state), do: {:ok, [{0, {:flushdb}}], state}

  def handle_record(%{op: :delete, old: old}, _, state) do
    {:ok, [{0, {:del, [old["id"]]}}], state}
  end

  def handle_record(%{new: row, old: old}, _, state) do
    remove = if old && old["id"] != row["id"], do: [{0, {:del, [old["id"]]}}], else: []
    {:ok, remove ++ [{0, {:set, row["id"], row["name"]}}], state}
  end
end

Veidrodelis.start_link(id: :products, backend: {:postgres, [
  hostname: "db", database: "shop", username: "reader",
  password: System.fetch_env!("PGPASSWORD"), publication: "catalog",
  slot: "catalog_1", slot_type: :persistent, callback_module: Catalog
]})
```

This example dedicates database 0 to one table. Use distinct keys or databases for additional tables. Configure TLS through Postgrex `:ssl`. Choose a unique lowercase slot name. On startup, the projection creates a `pgoutput` slot and exports a snapshot. A second connection imports it in a read-only repeatable-read transaction. After copying the rows, replication starts at the slot's consistent point. Writes made during the copy arrive in commit order.

`handle_snapshot_end(status, state)` defaults to `{:ready, [], state}`. The snapshot can still lag behind current writes. Each subsequent transaction commits all its local writes together. A readiness request inside a transaction waits for commit.

`Vdr.Postgres.Record` carries `:snapshot`, `:insert`, `:update`, `:delete` or `:truncate`. Column names and values use PostgreSQL text output. SQL NULL is `nil`. An unchanged out-of-line TOAST value can appear as `:unchanged`; retain the previous value if your mapping needs it. `old` can be absent or contain only replica identity columns. Use `REPLICA IDENTITY FULL` or retain previous rows for secondary indexes.

Avoid row filters, column lists and partitioned tables. Restart after schema or publication changes. `:snapshot_batch` defaults to 500 rows and `:snapshot_timeout` to 300,000 ms. A transaction can contain up to `:transaction_limit` rows and as many local operations (default 100,000). `:transaction_bytes` limits incoming row data to 64 MiB by default. Raise the limits before replaying larger transactions.

### PostgreSQL reconnects and slot ownership

`slot_type: :temporary` is the default. PostgreSQL releases the slot when the connection ends. Every reconnect takes a fresh snapshot. Readers can use the previous store during the copy.

Use `slot_type: :persistent` to resume after a connection loss. **Dedicate the named slot to this projection.** A fresh projection process drops and recreates an inactive, compatible `pgoutput` slot with that name in the current database. PostgreSQL does not record which application owns a slot. Veidrodelis refuses active or incompatible slots. A session advisory lock prevents another Veidrodelis instance from replacing the slot during the snapshot.

While disconnected, a published projection stays readable and can lag behind PostgreSQL. On reconnect, the same projection process resumes from the last locally committed log sequence number (LSN). It preserves callback state and skips transactions already applied. It does not call `handle_snapshot_end/2` again.

If the slot is missing, has lost required WAL, or has advanced beyond the local LSN, the projection blocks reads with `{:error, :diverged}` until the replacement store is ready. A change of PostgreSQL system or timeline also forces a fresh snapshot. An interrupted snapshot starts over. A process restart always requires a new snapshot because the store and callback state live in memory.

Check `Veidrodelis.Postgres.status/1` for the slot, rows copied, applied LSN and observed lag. Monitor `pg_replication_slots` and set `max_slot_wal_keep_size` to limit disk use during downtime. If PostgreSQL removes required write-ahead log (WAL) files, the next connection needs a fresh snapshot.

Stopping the projection stops its worker and attempts to drop the persistent slot within two seconds. A worker disconnect alone retains the slot. Cleanup checks the PostgreSQL system, timeline, database, advisory lock and slot configuration. The confirmed LSN must fall between the slot's starting LSN and the last locally applied LSN. These checks cannot distinguish every replacement, so never reuse a slot name while its projection is running.

A crash, connection failure or failed check can leave a slot retaining WAL. When retiring a projection, disable automatic restarts and stop it. If the slot remains, verify that it is inactive and belongs to the retired projection before dropping it:

```sql
SELECT pg_drop_replication_slot('catalog_1');
```

## Migrating Redis and Valkey

Move `host: "localhost", port: 6379` into `backend: {:redis, [host: "localhost", port: 6379]}`. Put Sentinel, TLS, credentials, command filters, ACK and transaction options in that same list. Use `Veidrodelis.Redis.get_replication_state/1` and `Veidrodelis.Redis.get_connected_to/1` for protocol diagnostics. See [Redis and Valkey replication](about.md#redis-and-valkey-replication) for examples.
