# AGENTS.md

This file provides guidance to coding agents working with code in this repository.

## Project Overview

Veidrodelis is an Elixir library that replicates Redis data into an in-process storage for instant, low-latency access.

The project is implemented in **Elixir** with **Rust NIFs** for critical parts:
- **vdr_ts_nif**: High-performance, thread-safe Term Storage (TS) for all Redis data types
- **vdr_redis_nif**: Streaming RDB parser and replication protocol handler

### Key Features
- Full Redis replication protocol support (PSYNC)
- High-performance Rust-based storage backend (`Vdr.TS`)
- Replica-side transaction support via `MULTI` and `EXEC`
- Batch command execution for atomic multi-operation updates
- Direct NIF access for high-performance reads (`Vdr.TS`)
- Support for all Redis data types: strings, lists, sets, sorted sets, hashes
- Efficient sorted set iteration without loading entire sets
- Automatic reconnection with exponential backoff
- SSL/TLS support for secure replication

## Release documentation

Write user-facing documentation as if the next release is already available.
Use the Hex dependency for that release in installation examples.
Do not suggest Git dependencies, branch checkouts or other workarounds for unreleased changes.

## Build and Development Commands

### Building
```bash
# Fetch dependencies and compile everything (including Rust NIFs)
mix deps.get
mix compile

# The compile step automatically builds:
# - Rust NIF: vdr_redis_nif (RDB and replication parser)
# - Rust NIF: vdr_ts_nif (Term Storage)
# The RDB parser decompresses LZF strings in Rust.
```

### Testing
```bash
# Run all ExUnit tests
mix test

# Run tests with verbose output
mix test --trace

# Run a specific test file
mix test test/veidrodelis/rdb_test.exs

# Include slow tests (reconnection, periodic ACK), excluded by default
mix test --include slow
```

To restart docker containers for testing, run:
```bash
just dc-restart
```

### Code Formatting
```bash
# Format Elixir code
mix format

# Check if code is formatted
mix format --check-formatted

# Format Rust code (the pre-commit hook checks it)
cargo fmt
```

## Architecture

Veidrodelis uses a Rust-based storage backend (`Vdr.TS`) for high-performance, thread-safe data access.

### Replication Flow

```
Redis Primary or Replica → TCP/SSL → Vdr.Redis.Replica →
  RDB/Command Stream → Vdr.Redis.Parser (Rust) →
  Commands → Vdr.Redis.Projection → Vdr.Projection.Storage → Vdr.TS

Kafka, MQTT or PostgreSQL → Vdr.Projection.Server →
  Vdr.Projection.Storage → Vdr.TS
```

### Read Path

```
Veidrodelis API → Registry Lookup →
  Vdr.TS.read_tx(ts_storage, db, [command]) (direct NIF call, no GenServer)
```

### Core Components

**Vdr.TS - Term Storage ([lib/veidrodelis/ts.ex](lib/veidrodelis/ts.ex))**
- High-performance, thread-safe Rust-native storage for all Redis data types
- NIF implementation: [native/vdr_ts_nif/src/lib.rs](native/vdr_ts_nif/src/lib.rs)
- Storage implementation: [native/vdr_ts_nif/src/storage/](native/vdr_ts_nif/src/storage/)
- Command dispatch: [native/vdr_ts_nif/src/read_commands.rs](native/vdr_ts_nif/src/read_commands.rs), [native/vdr_ts_nif/src/write_commands.rs](native/vdr_ts_nif/src/write_commands.rs)
- Multi-database support (db parameter)
- **Batch command execution** via `tx/2` - executes multiple write commands under single mutex lock
- Direct read operations (no GenServer overhead)
- Arc-based reference counting for efficient memory management
- **Lua transaction interface** via `read_tx/3` and `lua_load/2`
- **Write operations** via `tx/2` only
- **Read operations** via `read_tx/3` with a list of command tuples
- Rust dependencies: `im` (immutable data structures), `indexset`, `ordered-float`, `mlua` (LuaJIT)

**Vdr.Projection.Storage ([lib/veidrodelis/projection/storage.ex](lib/veidrodelis/projection/storage.ex))**
- Manages storage, publication, commits and watches for all projections.
- Builds replacement stores and switches readers when the replacement is ready.

**Vdr.Redis.Projection ([lib/veidrodelis/redis/projection.ex](lib/veidrodelis/redis/projection.ex))**
- Redis replication processor using Rust-native TS storage
- **Replica-side transaction support** via replication stream boundaries:
  - `MULTI` begins buffering commands.
  - Commands buffered during transaction
  - `EXEC` applies all buffered commands atomically via `Vdr.TS.tx/2`.
- Starts and publishes replacement stores at RDB boundaries.
- All Redis command types supported

**Vdr.Redis.Replica - Replication Client ([lib/veidrodelis/redis/replica.ex](lib/veidrodelis/redis/replica.ex))**
- GenServer implementing Redis replication protocol (PSYNC)
- Full and partial resync support
- Automatic reconnection with exponential backoff
- ACL and legacy authentication
- SSL/TLS support
- Periodic REPLCONF ACK
- State machine: init → auth → ping → replconf → psync → replication
- Callbacks: `init`, `handle_snapshot_start`, `handle_snapshot_end`, `handle_commands`, `handle_call`, `handle_info`, `handle_destroy`

**Vdr.Redis.Parser - Rust-based Parser ([lib/veidrodelis/redis/parser.ex](lib/veidrodelis/redis/parser.ex))**
- Rust NIF wrapper for streaming parser
- NIF implementation: [native/vdr_redis_nif/src/replica.rs](native/vdr_redis_nif/src/replica.rs)
- Handles RDB + command stream parsing
- States: WaitingRdb → ReadingRdb → Streaming
- Returns parsed commands and flags to `Vdr.Redis.Replica`

**RDB Parser ([lib/veidrodelis/redis/rdb.ex](lib/veidrodelis/redis/rdb.ex))**
- Rust-based RDB parser, used by the replica parser
- NIF implementation: [native/vdr_redis_nif/src/rdb.rs](native/vdr_redis_nif/src/rdb.rs)
- The Elixir wrapper `Vdr.Redis.RDB.create()` / `Vdr.Redis.RDB.data(parser, chunk)` is used only by tests
- Stateful streaming parser that processes opcodes sequentially
- Supports strings, lists, sets, sorted sets, hashes (including hashes with field TTLs)
- Handles listpack, intset, quicklist v2 and LZF encodings; skips streams, module values and function libraries

**Redis Callback Behavior ([lib/veidrodelis/redis/callback.ex](lib/veidrodelis/redis/callback.ex))**
- Defines callbacks for replication lifecycle events
- Main callback: `handle_commands/2` - called with each batch of parsed commands
- Returns: `{:ok, new_state}` or `{:error, reason}`

**Vdr.Registry ([lib/veidrodelis/registry.ex](lib/veidrodelis/registry.ex))**
- ETS-based registry for Veidrodelis instances
- Instance registration by ID, process monitoring, cleanup on crash
- Used for looking up projection processes by handle

## Implementation Notes

### Working with TS Storage
- TS (Term Storage) is a Rust NIF providing thread-safe storage with internal locking
- For atomic multi-command operations, always use `Vdr.TS.tx/2` to execute under a single mutex lock
- TS storage uses Arc-based reference counting - no need to manually manage memory
- Direct NIF calls bypass GenServer overhead for maximum read performance
- Multi-database support via the `db` parameter
- **CRITICAL**: All mutating functions (write operations) should return `Result<(), &'static str>` (i.e., `Ok(())` on success). They are only used for replication where return values are not needed. Only read operations should return meaningful data (counts, values, etc.)

### Working with Transactions
- `MULTI` starts buffering replicated commands. `EXEC` triggers atomic application via `Vdr.TS.tx/2`.
- Transaction state is tracked in the projection GenServer (buffer list)

### Working with the RDB parser
- Binary parsing uses little-endian for most integers (Redis convention)
- Ziplist/listpack entries contain back-length fields for reverse traversal
- Sorted set scores can be float, NaN, or infinity values
- Hash and sorted set entries are always paired (field/value or member/score)
- The parser is stateful (WaitingRdb → ReadingRdb → Streaming)

### Working with the Lua Interface
- **Architecture**: Each TS storage instance contains an embedded LuaJIT VM
- **Initialization**: Lua VM and all `ts.*` functions are created once in `new_lua()` in [native/vdr_ts_nif/src/storage/lua.rs](native/vdr_ts_nif/src/storage/lua.rs), called from `StorageInner::new()`
- **Function exposure**: All read-only TS functions are exposed to Lua via the `ts` global table
- **Execution model**:
  - Scripts/bytecode execute atomically under the storage mutex
  - A thread-local guard exposes the storage pointer and database ID only during a synchronous read.
  - Functions use `get_tx_ctx()` helper to extract storage and db
- **Performance optimizations**:
  - Lua functions created once (not per-execution)
  - Zero overhead function calls from Lua
  - Bytecode compilation via `lua_load/2` for script reuse
- **Adding new Lua functions**: When adding new read-only TS operations:
  1. Create the Lua function in `new_lua()` following the pattern
  2. Use `get_tx_ctx(&lua_ctx)` to get storage and db
  3. Call the underlying storage method
  4. Convert result to appropriate Lua type
  5. Register function in the `ts` table
  6. Add corresponding tests in `test/veidrodelis/integration/` (both direct and via `read_tx`)
- **Function naming**: Lua functions should match Elixir function names (e.g., `ts.get`, `ts.hget`, `ts.zfirst`)
- **Return values from Lua scripts** (types preserved):
  - Strings: Return as Elixir binary
  - Numbers: Return as Elixir integer or float (`inf`, `-inf` and NaN become `:pos_inf`, `:neg_inf` and `:nan`)
  - Booleans: Return as Elixir boolean (true/false)
  - nil: Return as Elixir nil atom
  - Lua tables (array-like, 1-indexed): Return as Elixir list
  - Lua tables (key-value): Return as Elixir map (string keys)
  - Nested tables: Recursively converted to nested lists/maps
  - Example: `{1, 2, {a=10}}` → `[1, 2, %{"a" => 10}]`
- **Dependencies**: Uses `mlua` crate with features: `["luajit", "vendored", "send"]`

### When adding new features
- Implement in Elixir in `lib/veidrodelis/*.ex`
- If adding to TS storage, also update Rust code in `native/vdr_ts_nif/src/storage/` and the dispatch in `native/vdr_ts_nif/src/read_commands.rs` or `native/vdr_ts_nif/src/write_commands.rs`
- **CRITICAL**: When adding new read-only TS functions, ALWAYS add corresponding Lua function in `new_lua()`:
  - Follow the existing pattern using `get_tx_ctx()` helper
  - Register the function in the `ts` table
  - Add tests in `test/veidrodelis/integration/` for both direct call and Lua execution via `read_tx`
  - This ensures feature parity between direct access and Lua transactions
- **CRITICAL**: When adding mutating ts functions, add `test/veidrodelis/integration/` tests.
- Add comprehensive documentation with `@doc` and examples
- Add tests in `test/veidrodelis/*_test.exs` (ExUnit). Do not start ad-hoc elixir scripts for testing, add a proper test module instead.
- Ensure proper typespecs for better tooling support
- In ExUnit setup method, do not stop processes started with `start_link`, with `on_exit` callback. They will be shutdown by the test framework.
- **CRITICAL** When adding logging to the tests, do not forget to set appropriate logging level in `test/test_helper.exs`
- **CRITICAL** When adding new commands to the test suite,
  -- first add them to the `issue_diverse_commands` and `verify_streaming_commands` functions in `test/veidrodelis/integration_test.exs`.
  -- Verify how the commands appear in the replica stream
  -- To figure out how the commands appear in the replica stream, use the `CollectorCallback` module in `test/veidrodelis/integration_test.exs` and lookup the commands in the `commands` list by uses key/keys.

### Working with Rust NIFs
- Two Rust crates: `vdr_redis_nif` (parsing) and `vdr_ts_nif` (storage)
- Both use Rustler for Elixir-Rust interop
- Compile automatically via `mix compile` (handled by Rustler)
- The RDB parser uses a safe Rust LZF decoder.
- Rust code should handle errors gracefully and return proper Elixir error tuples
