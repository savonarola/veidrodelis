# Release notes

## Unreleased

- Replicate `BITOP` and `BITFIELD` writes and hexadecimal `ZRANGESTORE` score bounds.
- Configure Lua instruction and memory limits at startup. The memory limit must be at least 1 MiB. Compiled scripts reuse the current VM after a snapshot swap.
- Report `:diverged` during forced recovery. Divergence telemetry includes command names, keys and reconnect delays. Stable streaming resets the delay.
- Release flushed datasets on a background thread. TLS connections report a missing system trust store as a connection error.
- TLS replication verifies the server certificate and hostname by default. Configure a private trust root through `ssl_opts` when needed.
- `lua_load/2` returns an opaque compiled script. Recompile stored bytecode from source. Scripts share one global environment per VM. Use `local` for temporary values.
- Multi-write server transactions, scripts and functions apply atomically on the projection. `__vdr_tx` is now an ordinary key.
- When a replicated write fails, the default policy requests a new snapshot. Reads return `{:error, :diverged}` until recovery. Set `on_write_error: :log` to continue serving reads after failures.
