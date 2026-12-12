defmodule Veidrodelis do
  @moduledoc """
  This is the main module for managing in-process replicas of Redis/Valkey data.

  This module provides a simple interface for starting/stopping/inspecting replica instances,
  as well as commands for accessing the replicated data.

  Veidrodelis instance is a single GenServer process that connects to Redis/Valkey, fetches
  the data via replication protocol and builds an in-memory projection of the data.

  The process is registered under global id which is used for reading the replicated
  data without calls to the replicating GenServer.

  ## Sample Usage

  ```elixir
    # Start a Veidrodelis instance
    {:ok, pid} = Veidrodelis.start_link(
      id: :my_instance,
      host: "localhost",
      port: 6379
    )

    # Query data using accessor functions
    {:ok, value} = Veidrodelis.get(:my_instance, 0, "mykey")
    {:ok, len} = Veidrodelis.llen(:my_instance, 0, "mylist")

    # Read ransacitons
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

  alias Vdr.RedisStream.Replica

  @type instance_id :: term()
  @opaque read_handle :: {Vdr.ReadHandle, Vdr.TS.reader()}
  @opaque store :: {Vdr.Store, Vdr.TS.storage()}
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

  Pass the handle to any read or write function. Processes on this node can
  share it. The VM releases the store when the last reference is collected.
  The options `:lua_instruction_limit` and `:lua_memory_limit` apply to scripts.

      {:ok, store} = Veidrodelis.new()
      {:ok, true} = Veidrodelis.set(store, 0, "name", "Alice")
      {:ok, "Alice"} = Veidrodelis.get(store, 0, "name")
  """
  @spec new(keyword()) :: {:ok, store()}
  def new(opts \\ []) do
    Keyword.validate!(opts, [:lua_instruction_limit, :lua_memory_limit])
    {:ok, {Vdr.Store, Vdr.TS.create(opts)}}
  end

  @doc """
  Runs a list of writes or a Lua script under one exclusive store lock.

  Each tuple contains a write function name and its arguments after the database.
  Commands run in order. An error appears in the result list and later commands
  still run. A Lua error stops the script. Neither form rolls back earlier writes.

  Scripts can call all reads and writes through `ts`. Use Lua arrays for lists
  and score-member pairs. Compile repeated scripts with `lua_load/2`.
  `read_tx/3` rejects writes, even for a compiled script.

      {:ok, store} = Veidrodelis.new()
      {:ok, [{:ok, 1}, {:ok, 4}]} =
        Veidrodelis.write_tx(store, 0, [{:incr, "n"}, {:incrby, "n", 3}])
      {:ok, 5} = Veidrodelis.write_tx(store, 0, "return ts.incr('n')")
  """
  @spec write_tx(store(), db(), [command()] | lua_script() | lua_compiled_script()) ::
          {:ok, term()} | {:error, term()}
  def write_tx({Vdr.Store, store}, db, input)
      when is_list(input) or is_binary(input) or is_reference(input),
      do: Vdr.TS.write(store, db, input)

  def write_tx({Vdr.Store, _}, _, _), do: {:error, :invalid_write_input}
  def write_tx(_, _, _), do: {:error, :read_only}

  for {name, args, result, description} <- [
        {:set, [:value], quote(do: true), "Sets a binary value and returns true."},
        {:setnx, [:value], quote(do: boolean()),
         "Sets a missing key and returns whether it was inserted."},
        {:del, [], quote(do: 0 | 1), "Deletes one key and returns the number removed."},
        {:incr, [], quote(do: integer()), "Increments a counter and returns its new value."},
        {:incrby, [:delta], quote(do: integer()),
         "Adds a signed integer and returns the new counter value."},
        {:hset, [:field, :value], quote(do: 0 | 1),
         "Sets a hash field and returns 1 for a new field or 0 for an update."},
        {:hincrby, [:field, :delta], quote(do: integer()),
         "Adds a signed integer to a hash field and returns its new value."},
        {:hdel, [:fields], quote(do: non_neg_integer()),
         "Deletes hash fields and returns the number removed."},
        {:sadd, [:members], quote(do: non_neg_integer()),
         "Adds set members and returns the number inserted."},
        {:srem, [:members], quote(do: non_neg_integer()),
         "Removes set members and returns the number removed."},
        {:lpush, [:values], quote(do: non_neg_integer()),
         "Prepends values in order and returns the new list length."},
        {:rpush, [:values], quote(do: non_neg_integer()),
         "Appends values and returns the new list length."},
        {:lpop, [], quote(do: binary() | nil), "Removes and returns the first value or nil."},
        {:rpop, [], quote(do: binary() | nil), "Removes and returns the last value or nil."},
        {:zadd, [:pairs], quote(do: non_neg_integer()),
         "Adds or updates score-member pairs and returns the number inserted."},
        {:zrem, [:members], quote(do: non_neg_integer()),
         "Removes sorted set members and returns the number removed."}
      ] do
    types =
      Enum.map(args, fn
        :delta -> quote(do: integer())
        :pairs -> quote(do: nonempty_list({score() | integer(), binary()}))
        arg when arg in [:members, :fields, :values] -> quote(do: nonempty_list(binary()))
        _ -> quote(do: binary())
      end)

    vars = Enum.map(args, &Macro.var(&1, nil))
    @doc description
    @spec unquote(name)(store(), db(), key(), unquote_splicing(types)) ::
            {:ok, unquote(result)} | {:error, term()}
    def unquote(name)({Vdr.Store, store}, db, key, unquote_splicing(vars)),
      do: Vdr.TS.write(store, db, {unquote(name), key, unquote_splicing(vars)})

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
  Starts a Veidrodelis instance that connects to Redis and processes replication stream.

  ## Options

    * `:id` - Veidrodelis instance ID, required
    * `:host` - Redis host (default: "localhost"). Cannot be used with `:sentinel`.
    * `:port` - Redis port (default: 6379). Cannot be used with `:sentinel`.
    * `:sentinel` - Sentinel configuration (keyword list). Cannot be used with `:host`/`:port`.
      * `:sentinels` - List of sentinel nodes (required), each with `:host` and `:port`
      * `:group` - Name of the primary group in sentinel (required)
      * `:role` - Server role to discover: `:primary` or `:replica` (default: `:primary`)
      * `:connect_opts` - Redix connection options for sentinel connections (optional)
      * `:replica_connect_opts` - Redix connection options for discovered Redis server (optional)
    * `:username` - Redis username for ACL authentication (default: nil). Only for direct connections.
    * `:password` - Redis password (default: nil). Only for direct connections.
    * `:ssl` - Use SSL/TLS (default: false). Only for direct connections.
    * `:ssl_opts` - SSL options (default: []). Only for direct connections.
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

  For full documentation of sentinel options and advanced features, see `Vdr.RedisStream.Replica`.

  ## Returns

    * `{:ok, pid}` - Successfully started (returns Replica GenServer PID)
    * `{:error, reason}` - Failed to start

  ## Examples

  ### Direct Connection

  ```elixir
  opts = [
    id: :my_instance,
    host: "localhost",
    port: 6379
  ]
  {:ok, pid} = Veidrodelis.start_link(opts)
  ```

  ### Sentinel Connection

  ```elixir
  opts = [
    id: :my_instance,
    sentinel: [
      sentinels: [
        [host: "sentinel1", port: 26379],
        [host: "sentinel2", port: 26379]
      ],
      group: "myprimary",
      role: :primary,
      # Optional: Connection options for sentinel
      connect_opts: [timeout: 1000],
      # Optional: Connection options for Redis server
      replica_connect_opts: [password: "redis_password", ssl: true]
    ]
  ]
  {:ok, pid} = Veidrodelis.start_link(opts)
  ```
  """
  @spec start_link(keyword()) :: {:ok, pid()} | {:error, term()}
  def start_link(opts) do
    Vdr.TSProj.start_link(opts)
  end

  @doc """
  Stops a Veidrodelis instance.
  """
  @spec stop(pid()) :: :ok
  def stop(pid) when is_pid(pid) do
    Replica.stop(pid)
  end

  @doc """
  Gets the current replication state of a Veidrodelis instance.
  Returns `:diverged` while a forced full resync is pending.
  """
  @spec get_replication_state(pid() | instance_id()) :: Replica.replica_state()
  def get_replication_state(pid) when is_pid(pid) do
    Replica.get_replication_state(pid)
  end

  def get_replication_state(id) do
    case Vdr.Registry.lookup(id) do
      {:ok, %Vdr.Handle{pid: pid}} ->
        Replica.get_replication_state(pid)

      :not_found ->
        raise "Veidrodelis instance with id #{id} not found"
    end
  end

  @doc """
  Gets the host and port of the currently connected Redis server.

  Returns the actual host and port that the Veidrodelis instance is connected to.
  For sentinel-based connections, this returns the discovered server address.
  For direct connections, this returns the configured host and port.

  ## Parameters

    * `pid_or_id` - Either the Replica GenServer PID or the Veidrodelis instance ID

  ## Returns

    * `{:ok, {host, port}}` - The connected host (string) and port (integer)
    * `{:error, :not_connected}` - Replica is not currently connected

  ## Examples

  ```elixir
  # Using instance ID
  {:ok, {host, port}} = Veidrodelis.get_connected_to(:my_instance)

  # Using PID directly
  {:ok, pid} = Veidrodelis.start_link(id: :test, host: "localhost", port: 6379)
  {:ok, {host, port}} = Veidrodelis.get_connected_to(pid)
  ```
  """
  @spec get_connected_to(pid() | instance_id()) ::
          {:ok, {String.t(), non_neg_integer()}} | {:error, :not_connected}
  def get_connected_to(pid) when is_pid(pid) do
    Replica.connected_to(pid)
  end

  def get_connected_to(id) do
    case Vdr.Registry.lookup(id) do
      {:ok, %Vdr.Handle{pid: pid}} ->
        Replica.connected_to(pid)

      :not_found ->
        raise "Veidrodelis instance with id #{id} not found"
    end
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
        Replica.call(pid, {:watch, self(), db, key, ref}, timeout)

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
        Replica.call(pid, {:watch_prefix, self(), db, prefix, ref}, timeout)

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
        |> Replica.call({:unwatch, self(), db, key}, timeout)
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
        |> Replica.call({:unwatch_prefix, self(), db, prefix}, timeout)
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
  Gets the value of a string key.
  """
  @spec get(instance_id(), db(), key()) :: {:ok, binary() | nil} | {:error, term()}
  defread(get(id, db, key))

  @doc """
  Returns up to `count` lexicographically first keys in the database.
  """
  @spec first(instance_id(), db(), non_neg_integer()) :: {:ok, [key()]} | {:error, term()}
  defread(first(id, db, count))

  @doc """
  Returns up to `count` lexicographically last keys in the database in reverse order.
  """
  @spec last(instance_id(), db(), non_neg_integer()) :: {:ok, [key()]} | {:error, term()}
  defread(last(id, db, count))

  @doc """
  Returns up to `count` keys after `key` in the database.
  """
  @spec next(instance_id(), db(), key(), non_neg_integer()) :: {:ok, [key()]} | {:error, term()}
  defread(next(id, db, key, count))

  @doc """
  Returns up to `count` keys before `key` in the database in reverse order.
  """
  @spec prev(instance_id(), db(), key(), non_neg_integer()) :: {:ok, [key()]} | {:error, term()}
  defread(prev(id, db, key, count))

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
  Gets up to `count` members from the beginning of a set.
  """
  @spec sfirst(instance_id(), db(), key(), non_neg_integer()) ::
          {:ok, [binary()]} | {:error, term()}
  defread(sfirst(id, db, key, count))

  @doc """
  Gets up to `count` members from the end of a set in reverse order.
  """
  @spec slast(instance_id(), db(), key(), non_neg_integer()) ::
          {:ok, [binary()]} | {:error, term()}
  defread(slast(id, db, key, count))

  @doc """
  Gets up to `count` members after the given member in a set.
  """
  @spec snext(instance_id(), db(), key(), binary(), non_neg_integer()) ::
          {:ok, [binary()]} | {:error, term()}
  defread(snext(id, db, key, member, count))

  @doc """
  Gets up to `count` members before the given member in a set.
  """
  @spec sprev(instance_id(), db(), key(), binary(), non_neg_integer()) ::
          {:ok, [binary()]} | {:error, term()}
  defread(sprev(id, db, key, member, count))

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
  Returns up to `count` lexicographically first field/value pairs in the hash stored at key.
  """
  @spec hfirst(instance_id(), db(), key(), non_neg_integer()) ::
          {:ok, [{hash_key(), binary()}]} | {:error, term()}
  defread(hfirst(id, db, key, count))

  @doc """
  Returns up to `count` lexicographically last field/value pairs in reverse order.
  """
  @spec hlast(instance_id(), db(), key(), non_neg_integer()) ::
          {:ok, [{hash_key(), binary()}]} | {:error, term()}
  defread(hlast(id, db, key, count))

  @doc """
  Returns up to `count` field/value pairs after `field` in the hash stored at key.
  """
  @spec hnext(instance_id(), db(), key(), binary(), non_neg_integer()) ::
          {:ok, [{hash_key(), binary()}]} | {:error, term()}
  defread(hnext(id, db, key, field, count))

  @doc """
  Returns up to `count` field/value pairs before `field` in the hash stored at key.
  """
  @spec hprev(instance_id(), db(), key(), binary(), non_neg_integer()) ::
          {:ok, [{hash_key(), binary()}]} | {:error, term()}
  defread(hprev(id, db, key, field, count))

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
  {:ok, pid} = Veidrodelis.start_link(id: :my_instance)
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
  Returns up to `count` member/score pairs from the start of the sorted set.
  """
  @spec zfirst(instance_id(), db(), key(), non_neg_integer()) ::
          {:ok, [{score(), binary()}]} | {:error, term()}
  defread(zfirst(id, db, key, count))

  @doc """
  Returns up to `count` member/score pairs from the end of the sorted set in reverse order.
  """
  @spec zlast(instance_id(), db(), key(), non_neg_integer()) ::
          {:ok, [{score(), binary()}]} | {:error, term()}
  defread(zlast(id, db, key, count))

  @doc """
  Returns up to `count` member/score pairs after `member` in the sorted set.
  """
  @spec znext(instance_id(), db(), key(), binary(), non_neg_integer()) ::
          {:ok, [{score(), binary()}]} | {:error, term()}
  defread(znext(id, db, key, member, count))

  @doc """
  Returns up to `count` member/score pairs before `member` in the sorted set.
  """
  @spec zprev(instance_id(), db(), key(), binary(), non_neg_integer()) ::
          {:ok, [{score(), binary()}]} | {:error, term()}
  defread(zprev(id, db, key, member, count))

  @doc """
  Executes multiple read-only commands or a Lua script atomically.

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

  Executes a Lua script atomically under the storage mutex. The script has access to:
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

      {:ok, pid} = Veidrodelis.start_link(id: :my_instance)
      script = "return ts.get('key1')"
      {:ok, result} = Veidrodelis.read_tx(:my_instance, 0, script)

  ## Returns

    * `{:ok, results}` - For commands: list of results. For scripts: the script's return value
    * `{:error, reason}` - Execution error
  """
  @spec read_tx(instance_id(), db(), [command()] | lua_script() | lua_compiled_script()) ::
          {:ok, term() | [{:ok, term()} | {:error, term()}]} | {:error, term()}
  def read_tx({kind, reader}, db, commands) when kind in [Vdr.ReadHandle, Vdr.Store] do
    Vdr.TS.read_tx(reader, db, commands)
  end

  def read_tx(id, db, commands) when is_list(commands) do
    case read_source(id) do
      source when is_reference(source) -> Vdr.TS.read_tx(source, db, commands)
      reason -> {:error, reason}
    end
  end

  def read_tx(id, db, script) when is_binary(script) or is_reference(script) do
    with_handle(id, :read_tx, [db, script])
  end

  @doc """
  Compiles Lua source into an opaque resource for repeated reads or writes on this node.

  Pass the opaque compiled script to `read_tx/3` instead of a script string.
  It can be reused on the same BEAM node. Recompile from source after a restart.
  Use it with the instance that compiled it. Calls through other instances wait for each other
  and reload the script each time the instance changes.
  This is useful when the same script will be executed multiple times.

  ## Examples

      {:ok, pid} = Veidrodelis.start_link(id: :my_instance)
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
    with_handle(id, :lua_load, [script])
  end

  defp with_handle(id, fun_name, fun_args, check_ready \\ false) do
    case Vdr.Registry.lookup(id) do
      {:ok, %Vdr.Handle{handle_state: handle_state, callback_module: callback_module}} ->
        if check_ready and not handle_state.ready do
          {:error, :not_ready}
        else
          Kernel.apply(callback_module, fun_name, [handle_state | fun_args])
        end

      :not_found ->
        {:error, :not_connected}
    end
  end

  @spec read_source(instance_id() | read_handle()) ::
          Vdr.TS.source() | :not_connected | :diverged | :not_ready
  defp read_source({Vdr.ReadHandle, reader}), do: reader
  defp read_source({Vdr.Store, store}), do: store
  defp read_source(id), do: Vdr.Registry.read_source(id)
end
