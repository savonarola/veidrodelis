defmodule Veidrodelis do
  @moduledoc """
  In-process storage for strings, hashes, lists, sets and sorted sets.

  Use the same read functions and `read_tx/3` with a standalone store or a projection.

  ## Standalone storage

  Use `standalone_storage/1` to create a writable store. Share the handle with
  other Elixir processes in the same BEAM VM. Use `write_tx/3` to group several writes.

  ```elixir
  {:ok, store} = Veidrodelis.standalone_storage()
  {:ok, 1} = Veidrodelis.incr(store, 0, "counter")
  {:ok, "1"} = Veidrodelis.get(store, 0, "counter")
  ```

  ## Projections

  Use `start_link/1` to follow Redis, Valkey, Kafka, MQTT or PostgreSQL. Write upstream and
  pass the projection ID to the read functions. Reads access the local projection
  directly, without calling the replication GenServer.

  ```elixir
    # Start a Veidrodelis instance
    {:ok, pid} = Veidrodelis.start_link(
      id: :my_instance,
      backend: {:redis, [host: "localhost", port: 6379]}
    )

    # Read locally once the initial snapshot has loaded
    {:ok, value} = Veidrodelis.get(:my_instance, 0, "mykey")
    {:ok, len} = Veidrodelis.llen(:my_instance, 0, "mylist")

    # Read transactions
    {:ok, [{:ok, debit}, {:ok, credit}]} = Veidrodelis.read_tx(:my_instance, 0, [
      {:get, "account:123:debit"},
      {:get, "account:123:credit"}
    ])

    # Read transactions via Lua script
    {:ok, [debit, credit]} = Veidrodelis.read_tx(
      :my_instance,
      0,
      "return {ts.get('account:123:debit'), ts.get('account:123:credit')}"
    )

    # Stop the instance
    :ok = Veidrodelis.stop(pid)
  ```

  ## Logging Metadata

  All processes started by Veidrodelis set `Logger.metadata(vdr: <id>)`
  so that log messages can be associated with a specific instance.
  To reveal this metadata in log output, configure the Elixir Logger formatter:

  ```elixir
  config :logger, :default_formatter,
    format: "$time $metadata[$level] $message\n",
    metadata: [:vdr]
  ```

  With this configuration, log messages will include the instance id, for example:

  ```
  14:32:10.123 vdr=my_instance [info] Connected to localhost:6379
  ```
  """

  @type backend :: :redis | :kafka | :mqtt | :postgres
  @type status :: :initializing | :ready | :diverged

  @type instance_id :: term()
  @opaque read_handle :: {Vdr.ReadHandle, Vdr.TS.reader()}
  @opaque store :: {Vdr.Store, Vdr.TS.storage()}
  @opaque ticket :: {pid(), pos_integer(), Vdr.TS.ticket()}
  @type key :: binary()
  @type hash_key :: binary()
  @typedoc """
  A sorted set score. BEAM floats cannot be infinite, so `+inf` and `-inf`
  scores are represented by the atoms `:pos_inf` and `:neg_inf`.
  """
  @type score :: float() | :pos_inf | :neg_inf
  @type value :: binary()
  @type db :: non_neg_integer()
  @type command :: tuple()
  @type lua_script :: binary()
  @opaque lua_compiled_script :: reference()

  # Public API

  @doc """
  Creates a local store without a replication connection.

  Pass the handle to any read or write function. Elixir processes in the same
  BEAM VM can share it. Both storage engines stay available after the creator
  exits while another process holds a handle.
  Use `storage: {:rocksdb, path: "/var/lib/my_app/scores"}` for persistent storage.
  Enable `config :veidrodelis, rocksdb: true` at compile time. When the VM collects
  the last handle, the RocksDB writer drains pending writes and closes the database.
  Set `sync: true` inside the RocksDB options to sync the write-ahead log on each commit.
  Check for `{:error, :conflict}` before relying on a write.
  The options `:lua_instruction_limit` and `:lua_memory_limit` apply to scripts.
  `:commit_interval` delays the first queued write by 1 ms by default.
  Set it to `0` to schedule a commit immediately. Small synchronous writes
  can run directly when the store is idle, regardless of the interval.

  Keys and hash fields do not expire. Use `del/3` or `hdel/4` to remove them.
  `msetex/3` and `hsetex/5` accept no expiration options.

      {:ok, store} = Veidrodelis.standalone_storage()
      {:ok, true} = Veidrodelis.set(store, 0, "name", "Alice")
      {:ok, "Alice"} = Veidrodelis.get(store, 0, "name")
  """
  @spec standalone_storage(keyword()) :: {:ok, store()} | {:error, term()}
  def standalone_storage(opts \\ []) do
    Keyword.validate!(opts, [
      :lua_instruction_limit,
      :lua_memory_limit,
      :commit_interval,
      :storage
    ])

    with {:ok, storage} <- Vdr.TS.standalone(opts), do: {:ok, {Vdr.Store, storage}}
  end

  @doc """
  Commit pending writes and close a standalone store for all holders.
  Reopen a RocksDB directory after this call returns. Check ticket results
  for individual write errors. Use `stop/1` for projections.
  """
  @spec close(store()) :: :ok | {:error, term()}
  def close({Vdr.Store, store}), do: Vdr.TS.close(store)
  def close(_), do: {:error, :read_only}

  @doc """
  Submits one write. Dropping its ticket does not cancel the write.
  A full queue blocks submission until the committer makes room.

      {:ok, first} = Veidrodelis.write_async(store, 0, {:set, "n", "1"})
      {:ok, last} = Veidrodelis.write_async(store, 0, {:incr, "n"})
      :ok = Veidrodelis.await(last)
      {:ok, true} = Veidrodelis.result(first)
      {:ok, 2} = Veidrodelis.result(last)
  """
  @spec write_async(store(), db(), command()) :: {:ok, ticket()} | {:error, term()}
  def write_async({Vdr.Store, store}, db, cmd) when is_tuple(cmd),
    do: Vdr.TS.submit(store, db, cmd)

  def write_async({Vdr.Store, _}, _, _), do: {:error, :invalid_write_input}
  def write_async(_, _, _), do: {:error, :read_only}

  @doc "Submits a `write_tx/3` transaction and returns a ticket for its entire result."
  @spec write_tx_async(store(), db(), [command()] | lua_script() | lua_compiled_script()) ::
          {:ok, ticket()} | {:error, term()}
  def write_tx_async({Vdr.Store, store}, db, input)
      when is_list(input) or is_reference(input) or is_binary(input),
      do: Vdr.TS.submit(store, db, input)

  def write_tx_async({Vdr.Store, _}, _, _), do: {:error, :invalid_write_input}
  def write_tx_async(_, _, _), do: {:error, :read_only}

  @doc "Checks whether the write has completed, including writes that returned errors."
  @spec committed?(ticket()) :: boolean()
  def committed?({_, _, ticket}), do: Vdr.TS.completed(ticket)

  @doc "Waits for this write and all earlier writes on this store. Check `result/1` for errors."
  @spec await(ticket()) :: :ok | {:error, :committer_down}
  def await({pid, epoch, _} = ticket) do
    if committed?(ticket) do
      :ok
    else
      case Vdr.TS.Committer.wait(pid, epoch) do
        :ok -> :ok
        error -> if committed?(ticket), do: :ok, else: error
      end
    end
  end

  @doc "Returns `:pending` or the original command or transaction result."
  @spec result(ticket()) :: :pending | {:ok, term()} | {:error, term()}
  def result({_, _, ticket}), do: Vdr.TS.ticket_result(ticket)

  @doc """
  Runs a list of writes or a Lua script under one exclusive store lock.

  Each tuple contains a write function name and its arguments after the database.
  Commands run in order. An error appears in the result list and later commands
  still run. A Lua error stops the script. Neither form rolls back earlier writes.

  Expiration commands such as `:pexpireat`, `:persist`, `:hpexpireat` and
  `:hpersist` return `{:error, reason}` in a command list. Lua does not expose
  these functions.

  Scripts can call all reads and writes through `ts`. Use Lua arrays for lists
  and tuples. Pass option atoms as strings. `hgetdel` and `bitfield` use false
  for missing array elements in Lua and nil in Elixir. Compile repeated scripts with `lua_load/2`.
  `read_tx/3` rejects writes, even for a compiled script.

      {:ok, store} = Veidrodelis.standalone_storage()
      {:ok, [{:ok, 1}, {:ok, 4}]} =
        Veidrodelis.write_tx(store, 0, [{:incr, "n"}, {:incrby, "n", 3}])
      {:ok, 5} = Veidrodelis.write_tx(store, 0, "return ts.incr('n')")

  To replace a dataset, prepare a second database. Swap it with the current
  database and clear the previous contents while holding the same lock.

      {:ok, true} = Veidrodelis.mset(store, 1, [{"n", "42"}])
      {:ok, [{:ok, true}, {:ok, true}]} =
        Veidrodelis.write_tx(store, 1, [{:swapdb, 0}, {:flushdb}])
      {:ok, "42"} = Veidrodelis.get(store, 0, "n")
  """
  @spec write_tx(store(), db(), [command()] | lua_script() | lua_compiled_script()) ::
          {:ok, term()} | {:error, term()}
  def write_tx({Vdr.Store, store}, db, input)
      when is_list(input) or is_binary(input) or is_reference(input),
      do: Vdr.TS.write(store, db, input)

  def write_tx({Vdr.Store, _}, _, _), do: {:error, :invalid_write_input}
  def write_tx(_, _, _), do: {:error, :read_only}

  @doc "Clears every database in the standalone store. In a batch use `{:flushall}`."
  @spec flushall(store()) :: {:ok, true} | {:error, term()}
  def flushall({Vdr.Store, store}), do: Vdr.TS.write(store, 0, {:flushall})
  def flushall(_), do: {:error, :read_only}

  @doc "Clears the selected database. In a batch use `{:flushdb}`."
  @spec flushdb(store(), db()) :: {:ok, true} | {:error, term()}
  def flushdb({Vdr.Store, store}, db), do: Vdr.TS.write(store, db, {:flushdb})
  def flushdb(_, _), do: {:error, :read_only}

  @type write_pairs :: nonempty_list({binary(), binary()})
  @type write_bound(t) :: :unbounded | {:included, t} | {:excluded, t} | t
  @type bitfield_write ::
          {boolean(), boolean(), pos_integer(), non_neg_integer(), integer(),
           binary() | :wrap | :sat | :fail}

  # Optional trailing arguments follow :optional. Each arity sends the same
  # tuple accepted by write_tx so the native dispatcher supplies defaults.
  for {name, args, result, description} <- [
        {:swapdb, [], quote(do: true),
         "Exchanges two databases atomically. Use `{:swapdb, other_db}` in a batch."},
        {:copy, [:destination, :optional, :replace, :target_db], quote(do: boolean()),
         "Copies a key. Defaults to the current database without replacing existing keys."},
        {:move, [:target_db, :optional, :replace], quote(do: boolean()),
         "Moves a key to another database. Returns false if missing or the destination exists without replacement."},
        {:move_key, [:target_db, :optional, :replace], quote(do: boolean()),
         "Alias for `move/4` and `move/5`."},
        {:rename, [:destination], quote(do: true),
         "Renames an existing key and replaces the destination."},
        {:renamenx, [:destination], quote(do: boolean()),
         "Renames an existing key only if the destination is missing."},
        {:unlink, [], quote(do: non_neg_integer()),
         "Deletes one key or a list of keys. Uses the same local deletion as `del/3`."},
        {:mset, [], quote(do: true), "Sets all key-value pairs."},
        {:msetex, [], quote(do: true), "Sets all key-value pairs without expiration."},
        {:msetnx, [], quote(do: boolean()), "Sets all pairs only if every key is missing."},
        {:getset, [:value], quote(do: binary() | nil),
         "Replaces a string and returns the previous value."},
        {:getdel, [], quote(do: binary() | nil),
         "Deletes a string and returns the previous value."},
        {:append, [:value], quote(do: non_neg_integer()),
         "Appends bytes and returns the new byte length."},
        {:setrange, [:offset, :value], quote(do: non_neg_integer()),
         "Writes bytes at an offset and returns the new byte length."},
        {:setbit, [:offset, :bit], quote(do: 0 | 1),
         "Sets a bit and returns its previous value."},
        {:bitop, [:destination, :keys], quote(do: non_neg_integer()),
         "Stores AND, OR, XOR or NOT of source strings and returns the byte length."},
        {:bitfield, [:writes], quote(do: [integer() | nil]),
         "Runs `{increment?, signed?, width, bit_offset, operand, overflow}` operations. Returns old values for SET and new values for increments. Failed overflows return nil."},
        {:decr, [], quote(do: integer()), "Subtracts one and returns the new counter value."},
        {:decrby, [:delta], quote(do: integer()),
         "Subtracts a signed integer and returns the new counter value."},
        {:set, [:value], quote(do: true), "Sets a binary value and returns true."},
        {:setnx, [:value], quote(do: boolean()),
         "Sets a missing key and returns whether it was inserted."},
        {:del, [], quote(do: non_neg_integer()),
         "Deletes one key or a list of keys and returns the number removed."},
        {:incr, [], quote(do: integer()), "Increments a counter and returns its new value."},
        {:incrby, [:delta], quote(do: integer()),
         "Adds a signed integer and returns the new counter value."},
        {:hset, [:field, :value], quote(do: 0 | 1),
         "Sets a hash field and returns 1 for a new field or 0 for an update."},
        {:hset, [:entries], quote(do: non_neg_integer()),
         "Sets field-value pairs and returns the number of new fields."},
        {:hmset, [:entries], quote(do: non_neg_integer()),
         "Sets field-value pairs and returns the number of new fields."},
        {:hsetnx, [:field, :value], quote(do: boolean()), "Inserts a field only if missing."},
        {:hsetex, [:mode, :entries], quote(do: boolean()),
         "Sets fields without expiration. Use `:nx` for all missing, `:xx` for all present or nil for unconditional writes."},
        {:hgetdel, [:fields], quote(do: [binary() | nil]),
         "Returns and deletes fields in order. Missing fields return nil."},
        {:hincrbyfloat, [:field, :amount], quote(do: float()),
         "Adds a finite number to a hash field and returns the new value."},
        {:hincrby, [:field, :delta], quote(do: integer()),
         "Adds a signed integer to a hash field and returns its new value."},
        {:hdel, [:fields], quote(do: non_neg_integer()),
         "Deletes hash fields and returns the number removed."},
        {:sadd, [:members], quote(do: non_neg_integer()),
         "Adds set members and returns the number inserted."},
        {:srem, [:members], quote(do: non_neg_integer()),
         "Removes set members and returns the number removed."},
        {:smove, [:destination, :member], quote(do: boolean()),
         "Moves a member between sets and returns whether it existed."},
        {:sunionstore, [:keys], quote(do: non_neg_integer()),
         "Stores the union of sets and returns its size."},
        {:sinterstore, [:keys], quote(do: non_neg_integer()),
         "Stores the intersection of sets and returns its size."},
        {:sdiffstore, [:keys], quote(do: non_neg_integer()),
         "Stores the difference of sets and returns its size."},
        {:lpush, [:values], quote(do: non_neg_integer()),
         "Prepends values in order and returns the new list length."},
        {:rpush, [:values], quote(do: non_neg_integer()),
         "Appends values and returns the new list length."},
        {:lpop, [], quote(do: binary() | nil), "Removes and returns the first value or nil."},
        {:rpop, [], quote(do: binary() | nil), "Removes and returns the last value or nil."},
        {:lpop, [:count], quote(do: [binary()]),
         "Pops up to count values from the left in removal order."},
        {:rpop, [:count], quote(do: [binary()]),
         "Pops up to count values from the right in removal order."},
        {:lpop_count, [:count], quote(do: [binary()]), "Alias for `lpop/4`."},
        {:rpop_count, [:count], quote(do: [binary()]), "Alias for `rpop/4`."},
        {:lpushx, [:values], quote(do: non_neg_integer()),
         "Prepends to an existing list and returns its length."},
        {:rpushx, [:values], quote(do: non_neg_integer()),
         "Appends to an existing list and returns its length."},
        {:lset, [:index, :value], quote(do: true),
         "Replaces the value at an existing list index."},
        {:ltrim, [:start, :stop], quote(do: true),
         "Keeps only the inclusive range of list indexes."},
        {:lrem, [:delta, :value], quote(do: non_neg_integer()),
         "Removes matches from the head for positive counts, tail for negative counts or all for zero. Returns the number removed."},
        {:linsert, [:position, :pivot, :value], quote(do: integer()),
         "Inserts at a pivot. Returns the new length, 0 for a missing list or -1 for a missing pivot."},
        {:lmove, [:destination, :from, :to], quote(do: binary() | nil),
         "Moves one value between list ends and returns it or nil."},
        {:rpoplpush, [:destination], quote(do: binary() | nil),
         "Moves the last value to the destination head and returns it or nil."},
        {:zadd, [:pairs], quote(do: non_neg_integer()),
         "Adds or updates score-member pairs and returns the number inserted."},
        {:zadd, [:pairs, :options], quote(do: non_neg_integer() | score() | nil),
         "Adds scored members with options. `:ch` counts changes. `:incr` returns the new score or nil if skipped."},
        {:zincrby, [:increment, :member], quote(do: score()),
         "Increments a member score and returns the new score."},
        {:zpopmin, [:optional, :count], quote(do: [{binary(), score()}]),
         "Pops the lowest scored members as member-score pairs. Defaults to one."},
        {:zpopmax, [:optional, :count], quote(do: [{binary(), score()}]),
         "Pops the highest scored members as member-score pairs. Defaults to one."},
        {:zremrangebyrank, [:start, :stop], quote(do: non_neg_integer()),
         "Removes a range of ranks and returns the number removed."},
        {:zremrangebyscore, [:min_score, :max_score], quote(do: non_neg_integer()),
         "Removes a score range and returns the number removed."},
        {:zremrangebylex, [:min_lex, :max_lex], quote(do: non_neg_integer()),
         "Removes a member range and returns the number removed."},
        {:zunionstore, [:keys, :optional, :weights, :aggregate], quote(do: non_neg_integer()),
         "Stores a weighted union and returns its size. Defaults to unit weights and `:sum`."},
        {:zinterstore, [:keys, :optional, :weights, :aggregate], quote(do: non_neg_integer()),
         "Stores a weighted intersection and returns its size. Defaults to unit weights and `:sum`."},
        {:zdiffstore, [:keys], quote(do: non_neg_integer()),
         "Stores a sorted set difference and returns its size."},
        {:zrangestore, [:source, :lower, :upper, :optional, :range_options],
         quote(do: non_neg_integer()),
         "Stores a sorted set range and returns its size. Supports BYSCORE, BYLEX, REV and LIMIT."},
        {:zrem, [:members], quote(do: non_neg_integer()),
         "Removes sorted set members and returns the number removed."}
      ],
      {required, optional} = Enum.split_while(args, &(&1 != :optional)),
      extra <- 0..max(0, length(optional) - 1),
      args = required ++ Enum.take(Enum.drop(optional, 1), extra) do
    {key_arg, key_type} =
      case name do
        :swapdb -> {:other_db, quote(do: db())}
        :bitop -> {:operation, quote(do: binary() | :and | :or | :xor | :not)}
        op when op in [:mset, :msetnx, :msetex] -> {:pairs, quote(do: write_pairs())}
        op when op in [:del, :unlink] -> {:keys, quote(do: key() | nonempty_list(key()))}
        _ -> {:key, quote(do: key())}
      end

    key = Macro.var(key_arg, nil)

    types =
      Enum.map(args, fn
        arg when arg in [:delta, :index, :start, :stop] -> quote(do: integer())
        arg when arg in [:offset, :count, :target_db] -> quote(do: non_neg_integer())
        :replace -> quote(do: boolean())
        :bit -> quote(do: 0 | 1)
        :writes -> quote(do: nonempty_list(bitfield_write()))
        :entries -> quote(do: write_pairs())
        :mode -> quote(do: :nx | :xx | nil)
        :amount -> quote(do: number())
        :position -> quote(do: :before | :after)
        arg when arg in [:from, :to] -> quote(do: :left | :right)
        :increment -> quote(do: integer() | score())
        :options -> quote(do: [:nx | :xx | :gt | :lt | :ch | :incr])
        :weights -> quote(do: [integer() | score()])
        :aggregate -> quote(do: :sum | :min | :max)
        arg when arg in [:min_score, :max_score] -> quote(do: write_bound(integer() | score()))
        arg when arg in [:min_lex, :max_lex] -> quote(do: write_bound(binary()))
        arg when arg in [:lower, :upper] -> quote(do: binary() | integer() | score())
        :range_options -> quote(do: [binary() | atom() | integer()])
        :pairs -> quote(do: nonempty_list({score() | integer(), binary()}))
        arg when arg in [:members, :fields, :values, :keys] -> quote(do: nonempty_list(binary()))
        _ -> quote(do: binary())
      end)

    vars = Enum.map(args, &Macro.var(&1, nil))
    @doc description
    @spec unquote(name)(store(), db(), unquote(key_type), unquote_splicing(types)) ::
            {:ok, unquote(result)} | {:error, term()}
    def unquote(name)({Vdr.Store, store}, db, unquote(key), unquote_splicing(vars)),
      do: Vdr.TS.write(store, db, {unquote(name), unquote(key), unquote_splicing(vars)})

    def unquote(name)(_, _, _, unquote_splicing(List.duplicate(quote(do: _), length(args)))),
      do: {:error, :read_only}
  end

  @doc """
  Returns a local read handle for a registered instance.

  Pass the handle instead of the instance ID to read functions to skip the
  registry lookup. It follows snapshot replacements and projection restarts
  under the same ID. Reads return `{:error, :not_connected}` between owners.
  Acquire a new handle if the registry itself restarts.

  ## Examples

      {:ok, handle} = Veidrodelis.handle(:my_instance)
      Veidrodelis.get(handle, 0, "key")
      Veidrodelis.read_tx(handle, 0, [{:get, "key"}, {:hget, "user", "name"}])
  """
  @spec handle(instance_id()) :: {:ok, read_handle()} | {:error, :not_connected}
  def handle(id), do: Vdr.Registry.read_handle(id)

  @doc """
  Starts a local projection. Supply `:id` and `backend: {name, options}`.
  See `Veidrodelis.Redis`, `Veidrodelis.Kafka`, `Veidrodelis.MQTT` and
  `Veidrodelis.Postgres` for source options and diagnostics.

  Keep `:storage`, `:commit_interval`, `:lua_instruction_limit`, `:lua_memory_limit`,
  `:reconnect`, `:reconnect_delay_ms` and `:max_reconnect_delay_ms` at the
  top level. Place Redis-specific options inside `{:redis, [...]}`.

  ## Redis and Valkey options and shared limits

    * `:id` - Veidrodelis instance ID, required
    * `:host` - Valkey host (default: "localhost"). Cannot be used with `:sentinel`.
    * `:port` - Valkey port (default: 6379). Cannot be used with `:sentinel`.
    * `:sentinel` - Sentinel configuration (keyword list). Cannot be used with `:host`/`:port`.
      * `:sentinels` - List of sentinel nodes (required), each with `:host` and `:port`
      * `:group` - Name of the primary group in sentinel (required)
      * `:role` - Server role to discover: `:primary` or `:replica` (default: `:primary`)
      * `:connect_opts` - Redix connection options for sentinel connections (optional)
      * `:replica_connect_opts` - Redix connection options for the discovered server (optional)
    * `:username` - Valkey username for ACL authentication (default: nil). Only for direct connections.
    * `:password` - Valkey password (default: nil). Only for direct connections.
    * `:ssl` - Use SSL/TLS (default: false). Only for direct connections.
    * `:ssl_opts` - SSL options (default: []). Only for direct connections.
    * `:commit_interval` - Milliseconds before committing pending stream writes (default: 1).
    * `:on_write_error` - `:resync` (default) requests a full snapshot on a replicated write error.
      Reads return `{:error, :diverged}` until recovery. `:log` logs the error and continues.
    * `:transaction_limit` - Maximum buffered commands between `MULTI` and `EXEC`
      (default: 100,000). Exceeding it forces a full resync.
    * `:lua_instruction_limit` - Instruction budget per Lua read (default: 1,000,000).
      The VM checks the budget every 10,000 instructions and rounds the limit up to a whole block.
    * `:lua_memory_limit` - Maximum Lua VM memory in bytes (default: 64 MiB, minimum: 1 MiB).
    * `:reconnect` - Enable automatic reconnection (default: true)
    * `:reconnect_delay_ms` - Initial delay before reconnection in ms (default: 1000)
    * `:max_reconnect_delay_ms` - Maximum delay between reconnection attempts in ms (default: 30000)
    * `:ack_interval_ms` - Interval for sending periodic REPLCONF ACK to the primary in ms (default: 1000).

  For full documentation of sentinel options and advanced features, see `Vdr.Redis.Replica`.

  ## Returns

    * `{:ok, pid}` - Started the projection. Check `ready?/1` for availability.
    * `{:error, reason}` - Failed to start

  ## Examples

  ### Direct Connection

  ```elixir
  opts = [
    id: :my_instance,
    backend: {:redis, [host: "localhost", port: 6379]}
  ]
  {:ok, pid} = Veidrodelis.start_link(opts)
  ```

  ### Sentinel Connection

  ```elixir
  opts = [
    id: :my_instance,
    backend: {:redis, [sentinel: [
      sentinels: [
        [host: "sentinel1", port: 26379],
        [host: "sentinel2", port: 26379]
      ],
      group: "myprimary",
      role: :primary,
      # Optional: Connection options for sentinel
      connect_opts: [timeout: 1000],
      # Optional: Connection options for the Valkey server
      replica_connect_opts: [password: "redis_password", ssl: true]
    ]]}
  ]
  {:ok, pid} = Veidrodelis.start_link(opts)
  ```
  """
  @spec start_link(keyword()) :: {:ok, pid()} | {:error, term()}
  def start_link(opts) do
    {backend, options} =
      case Keyword.fetch!(opts, :backend) do
        {name, options} when is_list(options) -> {name, options}
        _ -> raise ArgumentError, "expected backend: {name, options}"
      end

    Keyword.fetch!(opts, :id)

    unless is_boolean(Keyword.get(opts, :reconnect, true)),
      do: raise(ArgumentError, "expected boolean reconnect")

    common =
      Keyword.validate!(opts, [
        :id,
        :backend,
        :storage,
        :commit_interval,
        :lua_instruction_limit,
        :lua_memory_limit,
        :reconnect,
        :reconnect_delay_ms,
        :max_reconnect_delay_ms
      ])

    common = Keyword.delete(common, :backend)

    case backend do
      :redis ->
        Keyword.validate!(options, [
          :host,
          :port,
          :sentinel,
          :username,
          :password,
          :ssl,
          :ssl_opts,
          :command_filter,
          :ack_interval_ms,
          :on_write_error,
          :transaction_limit
        ])

        Vdr.Redis.Projection.start_link(common ++ options)

      :kafka ->
        Vdr.Projection.Server.start_link(:kafka, Veidrodelis.Kafka, options, common)

      :mqtt ->
        Vdr.Projection.Server.start_link(:mqtt, Veidrodelis.MQTT, options, common)

      :postgres ->
        Vdr.Projection.Server.start_link(:postgres, Veidrodelis.Postgres, options, common)

      _ ->
        raise ArgumentError, "unknown projection backend"
    end
  end

  @doc "Supervise several projections under their instance IDs."
  def child_spec(opts),
    do: %{id: Keyword.fetch!(opts, :id), start: {__MODULE__, :start_link, [opts]}}

  @doc """
  Stops a Veidrodelis instance.
  """
  @spec stop(pid()) :: :ok
  def stop(pid) when is_pid(pid) do
    GenServer.stop(pid)
  end

  @doc "Return the configured backend by instance ID or projection PID."
  @spec backend(instance_id()) :: backend() | {:error, :not_found}
  def backend(id) do
    case Vdr.Registry.resolve(id) do
      {:ok, handle} -> handle.backend
      :not_found -> {:error, :not_found}
    end
  end

  @doc "Return local read availability. A disconnected projection can still be ready."
  @spec status(instance_id()) :: status() | {:error, :not_found}
  def status(id) do
    case Vdr.Registry.resolve(id) do
      {:ok, %{handle_state: %{diverged: true}}} -> :diverged
      {:ok, %{handle_state: %{ready: true}}} -> :ready
      {:ok, _} -> :initializing
      :not_found -> {:error, :not_found}
    end
  end

  @doc "Return true if the instance has a readable local projection."
  @spec ready?(instance_id()) :: boolean()
  def ready?(id), do: status(id) == :ready

  defp projection_call(pid, message, timeout) do
    GenServer.call(pid, {:callback_call, message}, timeout)
  end

  @doc """
  Subscribes to updates for a specific key in a database.

  When the key is modified, the calling process will receive a message:
  `{ref, %Vdr.WatchEvent.Update{command: cmd, db: db}}`

  When the replica transitions to streaming mode after an RDB transfer, the calling
  process will receive: `{ref, %Vdr.WatchEvent.Init{}}`

  ## Parameters

    * `id` - Veidrodelis instance ID
    * `db` - Database number
    * `key` - The key to watch (binary)
    * `ref` - Reference value to identify this watch in notifications
    * `timeout` - The timeout for the call (default: 5000ms)

  ## Returns

    * `:ok` - Successfully subscribed
    * `{:error, :not_found}` - Instance not found
    * `{:error, :already_registered}` - This process is already watching this key

  ## Example

  ```elixir
  # Subscribe to key updates
  :ok = Veidrodelis.watch(:my_instance, 0, "user:123", :my_watch_ref)

  # Receive notifications
  receive do
    {:my_watch_ref, %Vdr.WatchEvent.Update{command: cmd, db: db}} ->
      IO.inspect({:update, cmd, db})

    {:my_watch_ref, %Vdr.WatchEvent.Init{}} ->
      IO.puts("Streaming mode started")
  end
  ```
  """
  @spec watch(instance_id(), db(), key(), term()) :: :ok | {:error, term()}
  def watch(id, db, key, ref, timeout \\ 5000) when is_integer(db) and is_binary(key) do
    case Vdr.Registry.lookup(id) do
      {:ok, %Vdr.Handle{pid: pid}} ->
        projection_call(pid, {:watch, self(), db, key, ref}, timeout)

      :not_found ->
        {:error, :not_found}
    end
  end

  @doc """
  Subscribes to updates for keys with a specific prefix in a database.

  When a modified key starts with the prefix, the calling process will receive a message:
  `{ref, %Vdr.WatchEvent.Update{command: cmd, db: db}}`

  When the replica transitions to streaming mode after an RDB transfer, the calling
  process will receive: `{ref, %Vdr.WatchEvent.Init{}}`

  ## Parameters

    * `id` - Veidrodelis instance ID
    * `db` - Database number
    * `prefix` - The key prefix to watch (binary)
    * `ref` - Reference value to identify this watch in notifications
    * `timeout` - The timeout for the call (default: 5000ms)

  ## Returns

    * `:ok` - Successfully subscribed
    * `{:error, :not_found}` - Instance not found
    * `{:error, :already_registered}` - This process is already watching this prefix

  ## Example

  ```elixir
  :ok = Veidrodelis.watch_prefix(:my_instance, 0, "user:123:", :my_watch_ref)

  receive do
    {:my_watch_ref, %Vdr.WatchEvent.Update{command: cmd, db: db}} ->
      IO.inspect({:prefix_update, cmd, db})
  end
  ```
  """
  @spec watch_prefix(instance_id(), db(), key(), term()) :: :ok | {:error, term()}
  def watch_prefix(id, db, prefix, ref, timeout \\ 5000)
      when is_integer(db) and is_binary(prefix) do
    case Vdr.Registry.lookup(id) do
      {:ok, %Vdr.Handle{pid: pid}} ->
        projection_call(pid, {:watch_prefix, self(), db, prefix, ref}, timeout)

      :not_found ->
        {:error, :not_found}
    end
  end

  @doc """
  Unsubscribes from updates for a specific key.

  Must be called from the process that called `watch/5`. The function removes
  messages for this watch that are already in the mailbox of the calling process.
  No messages for this watch arrive after the function returns. When another watch
  of the calling process uses the same `ref`, the function keeps the messages for
  that `ref`.

  ## Parameters

    * `id` - Veidrodelis instance ID
    * `db` - Database number
    * `key` - The key to unwatch (binary)
    * `timeout` - The timeout for the call (default: 5000ms)

  ## Returns

    * `:ok` - Successfully unsubscribed
    * `{:error, :not_found}` - Instance or watch not found

  ## Example

  ```elixir
  # Unsubscribe from key updates
  :ok = Veidrodelis.unwatch(:my_instance, 0, "user:123")
  ```
  """
  @spec unwatch(instance_id(), db(), key()) :: :ok | {:error, term()}
  def unwatch(id, db, key, timeout \\ 5000) when is_integer(db) and is_binary(key) do
    case Vdr.Registry.lookup(id) do
      {:ok, %Vdr.Handle{pid: pid}} ->
        pid
        |> projection_call({:unwatch, self(), db, key}, timeout)
        |> flush_watch_events()

      :not_found ->
        {:error, :not_found}
    end
  end

  @doc """
  Unsubscribes from updates for a specific key prefix.

  Must be called from the process that called `watch_prefix/5`. The function removes
  messages for this watch that are already in the mailbox of the calling process.
  No messages for this watch arrive after the function returns. When another watch
  of the calling process uses the same `ref`, the function keeps the messages for
  that `ref`.

  ## Parameters

    * `id` - Veidrodelis instance ID
    * `db` - Database number
    * `prefix` - The key prefix to unwatch (binary)
    * `timeout` - The timeout for the call (default: 5000ms)

  ## Returns

    * `:ok` - Successfully unsubscribed
    * `{:error, :not_found}` - Instance or prefix watch not found

  ## Example

  ```elixir
  :ok = Veidrodelis.unwatch_prefix(:my_instance, 0, "user:123:")
  ```
  """
  @spec unwatch_prefix(instance_id(), db(), key()) :: :ok | {:error, term()}
  def unwatch_prefix(id, db, prefix, timeout \\ 5000)
      when is_integer(db) and is_binary(prefix) do
    case Vdr.Registry.lookup(id) do
      {:ok, %Vdr.Handle{pid: pid}} ->
        pid
        |> projection_call({:unwatch_prefix, self(), db, prefix}, timeout)
        |> flush_watch_events()

      :not_found ->
        {:error, :not_found}
    end
  end

  # The replica sends watch events and the unwatch reply from the same process,
  # so all events for the removed watch are already in the mailbox.
  defp flush_watch_events({:ok, ref}) do
    receive do
      {^ref, %Vdr.WatchEvent.Update{}} -> flush_watch_events({:ok, ref})
      {^ref, %Vdr.WatchEvent.Init{}} -> flush_watch_events({:ok, ref})
    after
      0 -> :ok
    end
  end

  defp flush_watch_events(reply), do: reply

  # Data access methods

  import Vdr.TS, only: [defread: 1]

  @doc """
  Create a lazy cursor over database keys. Construction validates options and
  compiles any match pattern without reading the store. Read pages with `next/2` or
  all rows with `all/1`. Keep the initial cursor to run the same query again
  against the current data without recompiling the pattern.

  All scans accept `direction: :asc` (default) or `:desc` and at most one filter:

    * `prefix: key` restricts the scan to a binary or tuple prefix.
    * `from: {:inclusive, key}` or `{:exclusive, key}` sets the starting point
      in the requested direction. The key need not exist.
    * `match: pattern` returns bindings in variable number order. Use `:_`
      to ignore a field and `:"$1"`, `:"$2"`, etc. to bind fields. Repeated
      variables require equal values.
    * `match_object: pattern` returns matching entries.

  `encoding: :binary` is the default. Use `encoding: :tuple` for keys or
  members packed by `Vdr.Tuple.pack/1`. Hashes accept a pair of encodings
  for fields and values, for example `encoding: {:tuple, :binary}`.
  The encoding applies to filters and results. A mismatched prefix, starting
  point or pattern raises `ArgumentError` when the cursor is created.
  A malformed stored tuple returns `{:error, :invalid_tuple}` when read.
  The collection key passed to `sscan`, `hscan`, `lscan` or `zscan` is binary.
  Lists use zero-based positions for `:from` and do not support prefixes.

      cursor = Veidrodelis.scan(store, 0, prefix: "user:")
      {:ok, keys, rest} = Veidrodelis.next(cursor, 10)
      {:ok, remaining} = Veidrodelis.all(rest)
  """
  @spec scan(instance_id(), db(), keyword()) :: Vdr.Cursor.t()
  def scan(id, db, opts \\ []), do: Vdr.Cursor.new(id, db, :keys, nil, opts)

  for {name, kind, description} <- [
        {:sscan, :set, "set members in member order"},
        {:hscan, :hash,
         "hash `{field, value}` entries in field order. The field encoding controls `prefix:` and `from:`"},
        {:lscan, :list, "list elements in positional order"}
      ] do
    @doc "Create a lazy cursor over #{description}. See `scan/3` for options."
    @spec unquote(name)(instance_id(), db(), key(), keyword()) :: Vdr.Cursor.t()
    def unquote(name)(id, db, key, opts \\ []),
      do: Vdr.Cursor.new(id, db, unquote(kind), key, opts)
  end

  @doc """
  Create a lazy cursor over sorted set `{member, score}` entries.

  `order_by: :member` (default) orders by member bytes. `order_by: :score`
  orders by score and breaks ties by member. `direction: :desc` reverses both.

  In score order, `:from` takes a score. An exclusive start skips all members
  with that score. `:min_score` and `:max_score` are inclusive in both directions
  and can be combined with any one filter from `scan/3`. Scores may be integers,
  floats, `:neg_inf` or `:pos_inf`. Patterns see stored scores as floats or atoms.

      Veidrodelis.zscan(store, 0, "scores", encoding: :tuple, order_by: :score,
        min_score: 100, max_score: 200, match: {{"uk", :"$1"}, :"$2"})
      |> Veidrodelis.all()
  """
  @spec zscan(instance_id(), db(), key(), keyword()) :: Vdr.Cursor.t()
  def zscan(id, db, key, opts \\ []), do: Vdr.Cursor.new(id, db, :zset, key, opts)

  @doc """
  Inspect a cursor as a readable map. Tuple positions use decoded values.
  The map omits the store and native resources. An exhausted cursor returns
  `%{status: :done}`. Use `cursor_to_binary/1` for storage.

      Veidrodelis.cursor_inspect(Veidrodelis.sscan(store, 0, "users", prefix: "uk:"))
  """
  @spec cursor_inspect(Vdr.Cursor.t() | :done) :: map()
  defdelegate cursor_inspect(cursor), to: Vdr.Cursor, as: :describe

  @doc """
  Encode a cursor or `:done` with `Vdr.Tuple.pack/1`. The packed tuple holds
  the schema version, scan kind and numbered fields for the database, collection,
  scan options and position. It omits the store and native resources. Treat it
  as sensitive if the query contains private data.

      {:ok, rows, rest} = Veidrodelis.snext(store, 0, "users", limit: 10)
      saved = Veidrodelis.cursor_to_binary(rest)
  """
  @spec cursor_to_binary(Vdr.Cursor.t() | :done) :: binary()
  defdelegate cursor_to_binary(cursor), to: Vdr.Cursor.Codec, as: :encode

  @doc """
  Restore a saved cursor against the supplied store or replica. Rebuild the
  query without reading the store. Subsequent reads see the current data.
  Pass only trusted binaries from `cursor_to_binary/1`. The decoder skips
  unknown fields in a supported schema version. Invalid formats and
  unsupported versions raise `ArgumentError`. The decoder creates binding
  atoms `$0` through `$255` as needed. Higher-numbered binding atoms must
  already exist on the receiving VM.

      cursor = Veidrodelis.cursor_from_binary(store, saved)
      Veidrodelis.next(cursor, 10)
  """
  @spec cursor_from_binary(instance_id(), binary()) :: Vdr.Cursor.t() | :done
  defdelegate cursor_from_binary(id, binary), to: Vdr.Cursor.Codec, as: :decode

  @doc """
  Read up to `limit` results. The returned cursor resumes after the last
  examined entry. `:done` marks exhaustion. Reading `:done` returns an empty page.
  """
  @spec next(Vdr.Cursor.t() | :done, pos_integer()) :: Vdr.Cursor.page()
  def next(cursor, limit) when is_integer(limit) and limit > 0, do: Vdr.Cursor.next(cursor, limit)

  @doc """
  Scan database keys with the options from `scan/3`. Supply a positive integer
  for `:limit` to cap the result count. Continue with `next/2` or `all/1` on
  the returned cursor.

      {:ok, keys, rest} = Veidrodelis.next(store, 0, prefix: "user:", limit: 10)
  """
  @spec next(instance_id(), db(), keyword()) :: Vdr.Cursor.page()
  def next(id, db, opts), do: Vdr.Cursor.next(id, db, :keys, nil, opts)

  @doc """
  Read all remaining results. Return an error if any page fails.

  `limit` controls the number of entries examined per storage read, not the
  total number returned. It defaults to 512. Set `limit: :infinity` to read
  all remaining entries atomically. Writers wait until that read finishes.

      Veidrodelis.all(cursor, limit: 10)
      Veidrodelis.all(cursor, limit: :infinity)
  """
  @spec all(Vdr.Cursor.t() | :done, keyword()) :: {:ok, list()} | {:error, term()}
  def all(cursor, opts \\ []) do
    opts = Keyword.validate!(opts, limit: 512)
    Vdr.Cursor.all(cursor, opts[:limit])
  end

  @doc """
  Scan database keys and return all matches. Use the filters from `scan/3`.
  As in `all/2`, `:limit` controls entries examined per storage read
  (default 512). Use `limit: :infinity` for a single atomic read.

      Veidrodelis.all(store, 0, prefix: "user:")
  """
  @spec all(instance_id(), db(), keyword()) :: {:ok, list()} | {:error, term()}
  def all(id, db, opts), do: Vdr.Cursor.all(id, db, :keys, nil, opts)

  for {prefix, kind, entries} <- [
        {"s", :set, "set members"},
        {"h", :hash, "hash entries"},
        {"l", :list, "list elements"},
        {"z", :zset, "sorted set entries"}
      ] do
    page = :"#{prefix}next"
    all = :"#{prefix}all"

    @doc """
    Scan #{entries} with the options from `#{prefix}scan/4`. Supply a positive
    integer `:limit` to cap the result count. Continue with `next/2` or `all/1`.

        {:ok, rows, rest} = Veidrodelis.#{page}(store, 0, "items", limit: 10)
    """
    @spec unquote(page)(instance_id(), db(), key(), keyword()) :: Vdr.Cursor.page()
    def unquote(page)(id, db, key, opts),
      do: Vdr.Cursor.next(id, db, unquote(kind), key, opts)

    @doc """
    Return all matching #{entries} with the options from `#{prefix}scan/4`.
    `:limit` controls entries examined per read (default 512). Use `:infinity`
    to read the entire range atomically.

        Veidrodelis.#{all}(store, 0, "items", direction: :desc)
    """
    @spec unquote(all)(instance_id(), db(), key(), keyword()) :: {:ok, list()} | {:error, term()}
    def unquote(all)(id, db, key, opts \\ []),
      do: Vdr.Cursor.all(id, db, unquote(kind), key, opts)
  end

  for {prefix, kind, type} <- [
        {"", :keys, quote(do: binary())},
        {"s", :set, quote(do: binary())},
        {"h", :hash, quote(do: {binary(), binary()})},
        {"z", :zset, quote(do: {score(), binary()})}
      ],
      op <- [:first, :last, :next, :prev] do
    name = :"#{prefix}#{op}"
    key = if kind != :keys, do: Macro.var(:key, nil)
    position = if op in [:next, :prev], do: Macro.var(:position, nil)
    args = Enum.reject([key, position], &is_nil/1)
    types = List.duplicate(quote(do: binary()), length(args))
    reverse = op in [:last, :prev]

    @deprecated "Use #{prefix}scan and next/2 instead"
    @spec unquote(name)(instance_id(), db(), unquote_splicing(types), non_neg_integer()) ::
            {:ok, [unquote(type)]} | {:error, term()}
    @spec unquote(name)(
            instance_id(),
            db(),
            unquote_splicing(types),
            non_neg_integer(),
            keyword()
          ) ::
            {:ok, [unquote(type)]} | {:error, term()}
    def unquote(name)(id, db, unquote_splicing(args), count, opts \\ []) do
      Vdr.Cursor.legacy(
        id,
        db,
        unquote(kind),
        unquote(key),
        unquote(reverse),
        unquote(position),
        count,
        opts
      )
    end
  end

  @doc """
  Gets the value of a string key.
  """
  @spec get(instance_id(), db(), key()) :: {:ok, binary() | nil} | {:error, term()}
  defread(get(id, db, key))

  @doc """
  Returns the length of the list stored at key.
  """
  @spec llen(instance_id(), db(), key()) :: {:ok, non_neg_integer()} | {:error, term()}
  defread(llen(id, db, key))

  @doc """
  Returns the specified elements of the list stored at key.
  """
  @spec lrange(instance_id(), db(), key(), integer(), integer()) ::
          {:ok, [binary()]} | {:error, term()}
  defread(lrange(id, db, key, start_idx, stop_idx))

  @doc """
  Returns all members of the set stored at key.
  """
  @spec smembers(instance_id(), db(), key()) :: {:ok, [binary()]} | {:error, term()}
  defread(smembers(id, db, key))

  @doc """
  Returns the cardinality (number of elements) of the set stored at key.
  """
  @spec scard(instance_id(), db(), key()) :: {:ok, non_neg_integer()} | {:error, term()}
  defread(scard(id, db, key))

  @doc """
  Returns whether member is a member of the set stored at key.
  """
  @spec sismember(instance_id(), db(), key(), binary()) :: {:ok, boolean()} | {:error, term()}
  defread(sismember(id, db, key, member))

  @doc """
  Returns membership status for each member in the provided list.
  """
  @spec smismember(instance_id(), db(), key(), [binary()]) ::
          {:ok, [boolean()]} | {:error, term()}
  defread(smismember(id, db, key, members))

  @doc """
  Returns up to `count` random members from the set stored at key.
  """
  @spec srandmember(instance_id(), db(), key(), integer()) :: {:ok, [binary()]} | {:error, term()}
  defread(srandmember(id, db, key, count))

  @doc """
  Returns the union of the provided sets.
  """
  @spec sunion(instance_id(), db(), [key()]) :: {:ok, [binary()]} | {:error, term()}
  defread(sunion(id, db, keys))

  @doc """
  Returns the intersection of the provided sets.
  """
  @spec sinter(instance_id(), db(), [key()]) :: {:ok, [binary()]} | {:error, term()}
  defread(sinter(id, db, keys))

  @doc """
  Returns the difference of the provided sets (first key minus remaining keys).
  """
  @spec sdiff(instance_id(), db(), [key()]) :: {:ok, [binary()]} | {:error, term()}
  defread(sdiff(id, db, keys))

  @doc """
  Returns the cardinality of the intersection of the provided sets.
  """
  @spec sintercard(instance_id(), db(), [key()]) :: {:ok, non_neg_integer()} | {:error, term()}
  defread(sintercard(id, db, keys))

  @doc """
  Returns the value associated with field in the hash stored at key.
  """
  @spec hget(instance_id(), db(), key(), hash_key()) :: {:ok, binary() | nil} | {:error, term()}
  defread(hget(id, db, key, field))

  @doc """
  Returns the values associated with the specified fields in the hash stored at key.
  """
  @spec hmget(instance_id(), db(), key(), [hash_key()]) ::
          {:ok, [binary() | nil]} | {:error, term()}
  defread(hmget(id, db, key, fields))

  @doc """
  Returns all fields and values of the hash stored at key.
  """
  @spec hgetall(instance_id(), db(), key()) :: {:ok, [{hash_key(), binary()}]} | {:error, term()}
  defread(hgetall(id, db, key))

  @doc """
  Returns all field names in the hash stored at key.
  """
  @spec hkeys(instance_id(), db(), key()) :: {:ok, [hash_key()]} | {:error, term()}
  defread(hkeys(id, db, key))

  @doc """
  Returns all values in the hash stored at key.
  """
  @spec hvals(instance_id(), db(), key()) :: {:ok, [binary()]} | {:error, term()}
  defread(hvals(id, db, key))

  @doc """
  Returns the number of fields in the hash stored at key.
  """
  @spec hlen(instance_id(), db(), key()) :: {:ok, non_neg_integer()} | {:error, term()}
  defread(hlen(id, db, key))

  @doc """
  Returns `true` if `field` exists in the hash stored at key.
  """
  @spec hexists(instance_id(), db(), key(), hash_key()) :: {:ok, boolean()} | {:error, term()}
  defread(hexists(id, db, key, field))

  @doc """
  Returns the length of the value stored at `field` (string length).
  """
  @spec hstrlen(instance_id(), db(), key(), hash_key()) ::
          {:ok, non_neg_integer()} | {:error, term()}
  defread(hstrlen(id, db, key, field))

  @doc """
  Returns up to `count` random fields (and optional values) from the hash stored at key.
  """
  @spec hrandfield(instance_id(), db(), key(), integer(), boolean()) ::
          {:ok, [{hash_key(), binary()} | binary()]} | {:error, term()}
  defread(hrandfield(id, db, key, count, with_values \\ true))

  @doc """
  Returns the specified range of elements in the sorted set stored at key.

  If `with_scores` is `true`, returns a list of `{member, score}` tuples.
  If `with_scores` is `false`, returns a list of members only.
  """
  @spec zrange(instance_id(), db(), key(), integer(), integer(), boolean()) ::
          {:ok, [{binary(), score()}] | [binary()]} | {:error, term()}
  defread(zrange(id, db, key, start_idx, stop_idx, with_scores \\ true))

  @doc """
  Returns the cardinality (number of elements) of the sorted set stored at key.
  """
  @spec zcard(instance_id(), db(), key()) :: {:ok, non_neg_integer()} | {:error, term()}
  defread(zcard(id, db, key))

  @doc """
  Returns the score of member in the sorted set stored at key.
  """
  @spec zscore(instance_id(), db(), key(), any()) :: {:ok, score() | nil} | {:error, term()}
  defread(zscore(id, db, key, member))

  @doc """
  Returns all members in the sorted set stored at key with scores between min and max (inclusive).
  Use `:neg_inf` and `:pos_inf` for unbounded ranges.

  If `with_scores` is `true`, returns a list of `{member, score}` tuples.
  If `with_scores` is `false`, returns a list of members only.

  ## Examples

  ```elixir
  {:ok, pid} = Veidrodelis.start_link(id: :my_instance, backend: {:redis, []})
  {:ok, members} = Veidrodelis.zrangebyscore(:my_instance, 0, "myzset", 1.0, 3.0, true)
  # Returns: [{"one", 1.0}, {"two", 2.0}, {"three", 3.0}]

  {:ok, members} = Veidrodelis.zrangebyscore(:my_instance, 0, "myzset", 1.0, 3.0, false)
  # Returns: ["one", "two", "three"]
  ```
  """
  @spec zrangebyscore(instance_id(), db(), key(), score(), score(), boolean()) ::
          {:ok, [{binary(), score()}] | [binary()]} | {:error, term()}
  defread(zrangebyscore(id, db, key, min, max, with_scores \\ true))

  @doc """
  Returns the rank (0-based index) where the member would be in the sorted set,
  ordered from lowest to highest score. Returns `nil` if the member or key doesn't exist.
  """
  @spec zrank(instance_id(), db(), key(), binary()) ::
          {:ok, non_neg_integer() | nil} | {:error, term()}
  defread(zrank(id, db, key, member))

  @doc """
  Returns the rank (0-based index) where the member would be in the sorted set,
  ordered from highest to lowest score. Returns `nil` if the member or key doesn't exist.
  """
  @spec zrevrank(instance_id(), db(), key(), binary()) ::
          {:ok, non_neg_integer() | nil} | {:error, term()}
  defread(zrevrank(id, db, key, member))

  @doc """
  Executes multiple read-only commands or a Lua script atomically.

  All `first`, `last`, `next` and `prev` variants accept a final keyword list.
  Use `prefix: binary` or `min:` and `max:` bounds. Each bound accepts
  `:unbounded`, `{:included, binary}` or `{:excluded, binary}`. Cursors are
  exclusive. Bounds apply to keys, members or hash fields in byte order.

      Veidrodelis.sfirst(store, 0, "users", 20, prefix: "uk:")
      Veidrodelis.read_tx(store, 0, [{:first, 10, Vdr.Tuple.range({"user"})}])

  Lua accepts a final options table. Omit unbounded endpoints.

      ts.first(10, {prefix="user:"})
      ts.hlast("h", 10, {min={"included","a"}, max={"excluded","b"}})

  ## With a list of commands

  Executes multiple read commands atomically.
  Commands are executed in order and their results are returned as a list of tuples.

  ### Supported Commands

    * `{:get, key}` - Get string value
    * `{:first, count}` - Get up to `count` lexicographically first keys in the database
    * `{:last, count}` - Get up to `count` lexicographically last keys in the database
    * `{:next, key, count}` - Get up to `count` keys after `key`
    * `{:prev, key, count}` - Get up to `count` keys before `key`
    * `{:hget, key, field}` - Get hash field value
    * `{:hmget, key, fields}` - Get multiple hash field values
    * `{:hgetall, key}` - Get all hash fields and values
    * `{:hkeys, key}` - Get hash field names
    * `{:hvals, key}` - Get hash values
    * `{:hlen, key}` - Get hash length
    * `{:hexists, key, field}` - Check hash field existence
    * `{:hstrlen, key, field}` - Get hash field length
    * `{:hrandfield, key, count, with_values}` - Random hash field(s)
    * `{:hfirst, key, count}` - Get up to `count` field/value pairs from the beginning
    * `{:hlast, key, count}` - Get up to `count` field/value pairs from the end
    * `{:hnext, key, field, count}` - Get up to `count` field/value pairs after `field`
    * `{:hprev, key, field, count}` - Get up to `count` field/value pairs before `field`
    * `{:llen, key}` - Get list length
    * `{:lrange, key, start, stop}` - Get list range
    * `{:smembers, key}` - Get set members
    * `{:sismember, key, member}` - Check set membership
    * `{:scard, key}` - Get set cardinality
    * `{:smismember, key, members}` - Check membership of multiple members
    * `{:srandmember, key, count}` - Get random members
    * `{:sunion, keys}` - Union of sets
    * `{:sinter, keys}` - Intersection of sets
    * `{:sdiff, keys}` - Difference of sets
    * `{:sintercard, keys}` - Cardinality of intersection
    * `{:sfirst, key, count}` - Get up to `count` members from the beginning
    * `{:slast, key, count}` - Get up to `count` members from the end
    * `{:snext, key, member, count}` - Get up to `count` members immediately after `member`
    * `{:sprev, key, member, count}` - Get up to `count` members immediately before `member`
    * `{:zscore, key, member}` - Get sorted set member score
    * `{:zcard, key}` - Get sorted set cardinality
    * `{:zrange, key, start, stop, with_scores}` - Get sorted set range
    * `{:zrangebyscore, key, min, max, with_scores}` - Get sorted set range by score
    * `{:zrank, key, member}` - Get sorted set member rank
    * `{:zrevrank, key, member}` - Get sorted set member reverse rank
    * `{:zcount, key, min, max}` - Count sorted set members in score range
    * `{:zfirst, key, count}` - Get up to `count` member/score pairs from the beginning
    * `{:zlast, key, count}` - Get up to `count` member/score pairs from the end
    * `{:znext, key, member, count}` - Get up to `count` member/score pairs after `member`
    * `{:zprev, key, member, count}` - Get up to `count` member/score pairs before `member`

  ### Example
  ```elixir
    {:ok, [value1, value2]} = Veidrodelis.read_tx(:my_instance, 0, [
      {:get, "key1"},
      {:hget, "hash1", "field1"}
    ])
  ```

  ## With a Lua script

  Executes a Lua script atomically under the storage mutex.

  ### Lua cursors

  Use `ts.scan(opts)` for database keys or `ts.sscan(key, opts)`,
  `ts.hscan(key, opts)`, `ts.zscan(key, opts)` and `ts.lscan(key, opts)`
  for collections. Options are optional. Creating a cursor validates the
  query without reading storage.

  Use `ts.pack(array)` and `ts.unpack(binary)` for FoundationDB tuples.
  Use `ts.null` for nulls and single-key tables for tagged values, such as
  `{f32 = 1.5}`. See `Vdr.Tuple` for the supported types and limits.
  Scans default to `encoding="binary"`. Use `encoding="tuple"` for packed
  entries. Hashes accept separate field and value encodings, for example
  `encoding={"tuple", "binary"}`. Collection keys are always strings.

  Set `direction` to `"asc"` (default) or `"desc"`. Choose at most one filter:

  - `prefix` matches a string prefix or leading tuple elements, except on lists.
  - `from={"inclusive", start}` or `from={"exclusive", start}` starts in the
    scan direction. Use a zero-based list index or a score for score ordering.
  - `match` returns bindings in numeric order. Use `ts.var(n)` to bind a value
    and `ts.any` to ignore it. Repeated variables require equal values.
  - `match_object` returns complete matching entries.

  Hash rows are `{field, value}`. Sorted set rows are `{member, score}`.
  Sorted sets default to `order_by="member"`. Use `order_by="score"` with
  optional inclusive `min_score` and `max_score` bounds.

      local c = ts.zscan("scores", {
        encoding="tuple", order_by="score", min_score=100,
        match={{"uk", ts.var(1)}, ts.var(2)}
      })
      local rows, rest = ts.next(c, 10)
      return {rows, ts.all(rest)}

  `ts.next(cursor, limit)` returns rows and a new cursor or `nil` at the end.
  `ts.all(cursor)` returns all remaining rows. Its optional second argument
  accepts `{limit=10}` for batching or `{limit="infinity"}` for one pass.
  Both run inside the script's transaction. `ts.all(nil)` returns an empty array.

  ### Lua commands

  - `ts.get(key)` - Get a string value
  - `ts.first(count)` - Get first keys in the database
  - `ts.last(count)` - Get last keys in the database
  - `ts.next(key, count)` - Get next keys after given key
  - `ts.prev(key, count)` - Get previous keys before given key
  - `ts.hget(key, field)` - Get a hash field value
  - `ts.llen(key)` - Get list length
  - `ts.lrange(key, start, stop)` - Get list range
  - `ts.smembers(key)` - Get set members
  - `ts.sismember(key, member)` - Check set membership
  - `ts.scard(key)` - Get set cardinality
  - `ts.smismember(key, members)` - Check multiple members
  - `ts.srandmember(key, count)` - Get random members
  - `ts.sunion(keys)` - Union of sets
  - `ts.sinter(keys)` - Intersection of sets
  - `ts.sdiff(keys)` - Difference of sets
  - `ts.sintercard(keys)` - Intersection cardinality
  - `ts.sfirst(key, count)` - Get first set members
  - `ts.slast(key, count)` - Get last set members
  - `ts.snext(key, member, count)` - Get next set members
  - `ts.sprev(key, member, count)` - Get previous set members
  - `ts.hgetall(key)` - Get all hash fields and values
  - `ts.hmget(key, fields)` - Get multiple hash field values
  - `ts.hkeys(key)` - Get hash field names
  - `ts.hvals(key)` - Get hash values
  - `ts.hlen(key)` - Get hash length
  - `ts.hexists(key, field)` - Check if hash field exists
  - `ts.hstrlen(key, field)` - Get hash field length
  - `ts.hrandfield(key, count, with_values)` - Get random hash fields
  - `ts.hfirst(key, count)` - Get first hash field/value pairs
  - `ts.hlast(key, count)` - Get last hash field/value pairs
  - `ts.hnext(key, field, count)` - Get next hash fields after given field
  - `ts.hprev(key, field, count)` - Get previous hash fields before given field
  - `ts.zscore(key, member)` - Get sorted set member score
  - `ts.zcard(key)` - Get sorted set cardinality
  - `ts.zrange(key, start, stop)` - Get sorted set range
  - `ts.zrangebyscore(key, min, max)` - Get sorted set range by score
  - `ts.zrank(key, member)` - Get sorted set member rank
  - `ts.zrevrank(key, member)` - Get sorted set member reverse rank
  - `ts.zcount(key, min, max)` - Count sorted set members in score range
  - `ts.zfirst(key, count)` - Get first sorted set members
  - `ts.zlast(key, count)` - Get last sorted set members
  - `ts.znext(key, member, count)` - Get next sorted set members
  - `ts.zprev(key, member, count)` - Get previous sorted set members

  ### Example

      {:ok, pid} = Veidrodelis.start_link(id: :my_instance, backend: {:redis, []})
      script = "return ts.get('key1')"
      {:ok, result} = Veidrodelis.read_tx(:my_instance, 0, script)

  ## Returns

    * `{:ok, results}` - For commands: list of results. For scripts: the script's return value
    * `{:error, reason}` - Execution error
  """
  @spec read_tx(instance_id(), db(), [command()] | lua_script() | lua_compiled_script()) ::
          {:ok, term() | [{:ok, term()} | {:error, term()}]} | {:error, term()}
  def read_tx(id, db, commands)
      when is_list(commands) or is_binary(commands) or is_reference(commands) do
    case read_source(id) do
      :not_connected -> {:error, :not_connected}
      source -> Vdr.TS.read_tx(source, db, commands)
    end
  end

  @doc """
  Compiles Lua source into an opaque resource for repeated reads or writes on this node.

  Pass the opaque compiled script to `read_tx/3` instead of a script string.
  It can be reused on the same BEAM node. Recompile from source after a restart.
  Use it with the instance that compiled it. Calls through other instances wait for each other
  and reload the script each time the instance changes.
  This is useful when the same script will be executed multiple times.

  ## Examples

      {:ok, pid} = Veidrodelis.start_link(id: :my_instance, backend: {:redis, []})
      script = "return ts.get('key1')"
      {:ok, compiled} = Veidrodelis.lua_load(:my_instance, script)
      {:ok, result} = Veidrodelis.read_tx(:my_instance, 0, compiled)
  """
  @spec lua_load(instance_id(), lua_script()) :: {:ok, lua_compiled_script()} | {:error, term()}
  def lua_load({kind, reader}, script)
      when kind in [Vdr.ReadHandle, Vdr.Store] and is_binary(script) do
    Vdr.TS.lua_load(reader, script)
  end

  def lua_load(id, script) when is_binary(script) do
    # Compilation can use the projection VM before the first snapshot is ready.
    case Vdr.Registry.lookup(id) do
      {:ok, %Vdr.Handle{handle_state: state, callback_module: module}} ->
        module.lua_load(state, script)

      :not_found ->
        {:error, :not_connected}
    end
  end

  @doc false
  @spec read_source(instance_id() | read_handle()) :: Vdr.TS.source() | :not_connected
  def read_source({Vdr.ReadHandle, reader}), do: reader
  def read_source({Vdr.Store, store}), do: store
  def read_source(id), do: Vdr.Registry.read_source(id)
end
