# Release notes

## Unreleased

- Enable RocksDB with `config :veidrodelis, rocksdb: true`. Pass `storage: {:rocksdb, path: directory}` to a standalone store or projection. Memory remains the default.
- Resume Redis, Kafka and PostgreSQL projections from persistent checkpoints. Kafka and PostgreSQL callbacks must implement `dump/1` and `load/1` for persistent storage.
- Call `Veidrodelis.close/1` to drain pending writes and close a standalone store. `standalone_storage/1` returns `{:error, reason}` when RocksDB cannot open a directory.

- Start each projection with `id:` and `backend: {name, options}`. Move flat Redis and Valkey options into `backend: {:redis, options}`. Keep reconnect, commit and Lua limits at the top level.
- Move `get_connected_to/1` and `get_replication_state/1` to `Veidrodelis.Redis`. Use `Veidrodelis.backend/1`, `status/1` and `ready?/1` for any projection.
- Follow Kafka topics, MQTT subscriptions and PostgreSQL publications. Supply a callback module to map source records to local writes. See the [projection guide](doc/projections.md).

## 0.2.0

### Standalone storage and writes

- Create an in-memory store with `standalone_storage/1`. Share it across processes in one BEAM VM. Use the same read API as a replica.
- Run atomic command batches and Lua updates with `write_tx/3`. Small synchronous writes run directly when the store is idle.
- Submit writes with `write_async/3` or `write_tx_async/3`. Call `await/1` on the returned ticket to wait for commit. Standalone and replication writers can commit queued updates together.

### Tuples and scans

- Encode ordered composite keys and structured values with FoundationDB tuple encoding in Elixir and Lua.
- Scan keys, sets, hashes, lists and sorted sets with immutable cursors. Use `next/2` or `all/2` to read results. Scans support tuple patterns and variable bindings. Cursors do not hold a snapshot.
- Use the optional Redis and Valkey module to pack tuples and run commands with tuple arguments. Append `UNPACK` to decode replies or `UNPACK TYPED` to preserve type markers.

### Replication and upgrade notes

- Replicate `BITOP` and `BITFIELD` writes and hexadecimal `ZRANGESTORE` score bounds.
- Configure Lua instruction and memory limits at startup. The memory limit must be at least 1 MiB. Compiled scripts reuse the current VM after a snapshot swap.
- Report `:diverged` during forced recovery. Divergence telemetry includes command names, keys and reconnect delays. Stable streaming resets the delay.
- Release flushed datasets on a background thread. TLS connections report a missing system trust store as a connection error.
- TLS replication verifies the server certificate and hostname by default. Configure a private trust root through `ssl_opts` when needed.
- `lua_load/2` returns an opaque compiled script. Recompile stored bytecode from source. Scripts share one global environment per VM. Use `local` for temporary values.
- Multi-write server transactions, scripts and functions apply atomically on the projection. `__vdr_tx` is now an ordinary key.
- When a replicated write fails, the default policy requests a new snapshot. Reads return `{:error, :diverged}` until recovery. Set `on_write_error: :log` to continue serving reads after failures.
