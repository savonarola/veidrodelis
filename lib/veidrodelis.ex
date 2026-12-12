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

  @doc """
  Gets the value of a string key.
  """
  @spec get(instance_id(), db(), key()) :: {:ok, binary() | nil} | {:error, term()}
  def get(id, db, key) do
    with_single_command_read_tx(id, db, {:get, key})
  end

  @doc """
  Returns up to `count` lexicographically first keys in the database.
  """
  @spec first(instance_id(), db(), non_neg_integer()) :: {:ok, [key()]} | {:error, term()}
  def first(id, db, count) do
    with_single_command_read_tx(id, db, {:first, count})
  end

  @doc """
  Returns up to `count` lexicographically last keys in the database in reverse order.
  """
  @spec last(instance_id(), db(), non_neg_integer()) :: {:ok, [key()]} | {:error, term()}
  def last(id, db, count) do
    with_single_command_read_tx(id, db, {:last, count})
  end

  @doc """
  Returns up to `count` keys after `key` in the database.
  """
  @spec next(instance_id(), db(), key(), non_neg_integer()) :: {:ok, [key()]} | {:error, term()}
  def next(id, db, key, count) do
    with_single_command_read_tx(id, db, {:next, key, count})
  end

  @doc """
  Returns up to `count` keys before `key` in the database in reverse order.
  """
  @spec prev(instance_id(), db(), key(), non_neg_integer()) :: {:ok, [key()]} | {:error, term()}
  def prev(id, db, key, count) do
    with_single_command_read_tx(id, db, {:prev, key, count})
  end

  @doc """
  Returns the length of the list stored at key.
  """
  @spec llen(instance_id(), db(), key()) :: {:ok, non_neg_integer()} | {:error, term()}
  def llen(id, db, key) do
    with_single_command_read_tx(id, db, {:llen, key})
  end

  @doc """
  Returns the specified elements of the list stored at key.
  """
  @spec lrange(instance_id(), db(), key(), integer(), integer()) ::
          {:ok, [binary()]} | {:error, term()}
  def lrange(id, db, key, start_idx, stop_idx) do
    with_single_command_read_tx(id, db, {:lrange, key, start_idx, stop_idx})
  end

  @doc """
  Returns all members of the set stored at key.
  """
  @spec smembers(instance_id(), db(), key()) :: {:ok, [binary()]} | {:error, term()}
  def smembers(id, db, key) do
    with_single_command_read_tx(id, db, {:smembers, key})
  end

  @doc """
  Returns the cardinality (number of elements) of the set stored at key.
  """
  @spec scard(instance_id(), db(), key()) :: {:ok, non_neg_integer()} | {:error, term()}
  def scard(id, db, key) do
    with_single_command_read_tx(id, db, {:scard, key})
  end

  @doc """
  Returns whether member is a member of the set stored at key.
  """
  @spec sismember(instance_id(), db(), key(), binary()) :: {:ok, boolean()} | {:error, term()}
  def sismember(id, db, key, member) do
    with_single_command_read_tx(id, db, {:sismember, key, member})
  end

  @doc """
  Returns membership status for each member in the provided list.
  """
  @spec smismember(instance_id(), db(), key(), [binary()]) ::
          {:ok, [boolean()]} | {:error, term()}
  def smismember(id, db, key, members) do
    with_single_command_read_tx(id, db, {:smismember, key, members})
  end

  @doc """
  Returns up to `count` random members from the set stored at key.
  """
  @spec srandmember(instance_id(), db(), key(), integer()) :: {:ok, [binary()]} | {:error, term()}
  def srandmember(id, db, key, count) do
    with_single_command_read_tx(id, db, {:srandmember, key, count})
  end

  @doc """
  Returns the union of the provided sets.
  """
  @spec sunion(instance_id(), db(), [key()]) :: {:ok, [binary()]} | {:error, term()}
  def sunion(id, db, keys) do
    with_single_command_read_tx(id, db, {:sunion, keys})
  end

  @doc """
  Returns the intersection of the provided sets.
  """
  @spec sinter(instance_id(), db(), [key()]) :: {:ok, [binary()]} | {:error, term()}
  def sinter(id, db, keys) do
    with_single_command_read_tx(id, db, {:sinter, keys})
  end

  @doc """
  Returns the difference of the provided sets (first key minus remaining keys).
  """
  @spec sdiff(instance_id(), db(), [key()]) :: {:ok, [binary()]} | {:error, term()}
  def sdiff(id, db, keys) do
    with_single_command_read_tx(id, db, {:sdiff, keys})
  end

  @doc """
  Returns the cardinality of the intersection of the provided sets.
  """
  @spec sintercard(instance_id(), db(), [key()]) :: {:ok, non_neg_integer()} | {:error, term()}
  def sintercard(id, db, keys) do
    with_single_command_read_tx(id, db, {:sintercard, keys})
  end

  @doc """
  Gets up to `count` members from the beginning of a set.
  """
  @spec sfirst(instance_id(), db(), key(), non_neg_integer()) ::
          {:ok, [binary()]} | {:error, term()}
  def sfirst(id, db, key, count) do
    with_single_command_read_tx(id, db, {:sfirst, key, count})
  end

  @doc """
  Gets up to `count` members from the end of a set in reverse order.
  """
  @spec slast(instance_id(), db(), key(), non_neg_integer()) ::
          {:ok, [binary()]} | {:error, term()}
  def slast(id, db, key, count) do
    with_single_command_read_tx(id, db, {:slast, key, count})
  end

  @doc """
  Gets up to `count` members after the given member in a set.
  """
  @spec snext(instance_id(), db(), key(), binary(), non_neg_integer()) ::
          {:ok, [binary()]} | {:error, term()}
  def snext(id, db, key, member, count) do
    with_single_command_read_tx(id, db, {:snext, key, member, count})
  end

  @doc """
  Gets up to `count` members before the given member in a set.
  """
  @spec sprev(instance_id(), db(), key(), binary(), non_neg_integer()) ::
          {:ok, [binary()]} | {:error, term()}
  def sprev(id, db, key, member, count) do
    with_single_command_read_tx(id, db, {:sprev, key, member, count})
  end

  @doc """
  Returns the value associated with field in the hash stored at key.
  """
  @spec hget(instance_id(), db(), key(), hash_key()) :: {:ok, binary() | nil} | {:error, term()}
  def hget(id, db, key, field) do
    with_single_command_read_tx(id, db, {:hget, key, field})
  end

  @doc """
  Returns the values associated with the specified fields in the hash stored at key.
  """
  @spec hmget(instance_id(), db(), key(), [hash_key()]) ::
          {:ok, [binary() | nil]} | {:error, term()}
  def hmget(id, db, key, fields) do
    with_single_command_read_tx(id, db, {:hmget, key, fields})
  end

  @doc """
  Returns all fields and values of the hash stored at key.
  """
  @spec hgetall(instance_id(), db(), key()) :: {:ok, [{hash_key(), binary()}]} | {:error, term()}
  def hgetall(id, db, key) do
    with_single_command_read_tx(id, db, {:hgetall, key})
  end

  @doc """
  Returns all field names in the hash stored at key.
  """
  @spec hkeys(instance_id(), db(), key()) :: {:ok, [hash_key()]} | {:error, term()}
  def hkeys(id, db, key) do
    with_single_command_read_tx(id, db, {:hkeys, key})
  end

  @doc """
  Returns all values in the hash stored at key.
  """
  @spec hvals(instance_id(), db(), key()) :: {:ok, [binary()]} | {:error, term()}
  def hvals(id, db, key) do
    with_single_command_read_tx(id, db, {:hvals, key})
  end

  @doc """
  Returns the number of fields in the hash stored at key.
  """
  @spec hlen(instance_id(), db(), key()) :: {:ok, non_neg_integer()} | {:error, term()}
  def hlen(id, db, key) do
    with_single_command_read_tx(id, db, {:hlen, key})
  end

  @doc """
  Returns `true` if `field` exists in the hash stored at key.
  """
  @spec hexists(instance_id(), db(), key(), hash_key()) :: {:ok, boolean()} | {:error, term()}
  def hexists(id, db, key, field) do
    with_single_command_read_tx(id, db, {:hexists, key, field})
  end

  @doc """
  Returns the length of the value stored at `field` (string length).
  """
  @spec hstrlen(instance_id(), db(), key(), hash_key()) ::
          {:ok, non_neg_integer()} | {:error, term()}
  def hstrlen(id, db, key, field) do
    with_single_command_read_tx(id, db, {:hstrlen, key, field})
  end

  @doc """
  Returns up to `count` random fields (and optional values) from the hash stored at key.
  """
  @spec hrandfield(instance_id(), db(), key(), integer(), boolean()) ::
          {:ok, [{hash_key(), binary()} | binary()]} | {:error, term()}
  def hrandfield(id, db, key, count, with_values \\ true) do
    with_single_command_read_tx(id, db, {:hrandfield, key, count, with_values})
  end

  @doc """
  Returns up to `count` lexicographically first field/value pairs in the hash stored at key.
  """
  @spec hfirst(instance_id(), db(), key(), non_neg_integer()) ::
          {:ok, [{hash_key(), binary()}]} | {:error, term()}
  def hfirst(id, db, key, count) do
    with_single_command_read_tx(id, db, {:hfirst, key, count})
  end

  @doc """
  Returns up to `count` lexicographically last field/value pairs in reverse order.
  """
  @spec hlast(instance_id(), db(), key(), non_neg_integer()) ::
          {:ok, [{hash_key(), binary()}]} | {:error, term()}
  def hlast(id, db, key, count) do
    with_single_command_read_tx(id, db, {:hlast, key, count})
  end

  @doc """
  Returns up to `count` field/value pairs after `field` in the hash stored at key.
  """
  @spec hnext(instance_id(), db(), key(), binary(), non_neg_integer()) ::
          {:ok, [{hash_key(), binary()}]} | {:error, term()}
  def hnext(id, db, key, field, count) do
    with_single_command_read_tx(id, db, {:hnext, key, field, count})
  end

  @doc """
  Returns up to `count` field/value pairs before `field` in the hash stored at key.
  """
  @spec hprev(instance_id(), db(), key(), binary(), non_neg_integer()) ::
          {:ok, [{hash_key(), binary()}]} | {:error, term()}
  def hprev(id, db, key, field, count) do
    with_single_command_read_tx(id, db, {:hprev, key, field, count})
  end

  @doc """
  Returns the specified range of elements in the sorted set stored at key.

  If `with_scores` is `true`, returns a list of `{member, score}` tuples.
  If `with_scores` is `false`, returns a list of members only.
  """
  @spec zrange(instance_id(), db(), key(), integer(), integer(), boolean()) ::
          {:ok, [{binary(), score()}] | [binary()]} | {:error, term()}
  def zrange(id, db, key, start_idx, stop_idx, with_scores \\ true) do
    with_single_command_read_tx(id, db, {:zrange, key, start_idx, stop_idx, with_scores})
  end

  @doc """
  Returns the cardinality (number of elements) of the sorted set stored at key.
  """
  @spec zcard(instance_id(), db(), key()) :: {:ok, non_neg_integer()} | {:error, term()}
  def zcard(id, db, key) do
    with_single_command_read_tx(id, db, {:zcard, key})
  end

  @doc """
  Returns the score of member in the sorted set stored at key.
  """
  @spec zscore(instance_id(), db(), key(), any()) :: {:ok, score() | nil} | {:error, term()}
  def zscore(id, db, key, member) do
    with_single_command_read_tx(id, db, {:zscore, key, member})
  end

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
  def zrangebyscore(id, db, key, min, max, with_scores \\ true) do
    with_single_command_read_tx(id, db, {:zrangebyscore, key, min, max, with_scores})
  end

  @doc """
  Returns the rank (0-based index) where the member would be in the sorted set,
  ordered from lowest to highest score. Returns `nil` if the member or key doesn't exist.
  """
  @spec zrank(instance_id(), db(), key(), binary()) ::
          {:ok, non_neg_integer() | nil} | {:error, term()}
  def zrank(id, db, key, member) do
    with_single_command_read_tx(id, db, {:zrank, key, member})
  end

  @doc """
  Returns the rank (0-based index) where the member would be in the sorted set,
  ordered from highest to lowest score. Returns `nil` if the member or key doesn't exist.
  """
  @spec zrevrank(instance_id(), db(), key(), binary()) ::
          {:ok, non_neg_integer() | nil} | {:error, term()}
  def zrevrank(id, db, key, member) do
    with_single_command_read_tx(id, db, {:zrevrank, key, member})
  end

  @doc """
  Returns up to `count` member/score pairs from the start of the sorted set.
  """
  @spec zfirst(instance_id(), db(), key(), non_neg_integer()) ::
          {:ok, [{score(), binary()}]} | {:error, term()}
  def zfirst(id, db, key, count) do
    with_single_command_read_tx(id, db, {:zfirst, key, count})
  end

  @doc """
  Returns up to `count` member/score pairs from the end of the sorted set in reverse order.
  """
  @spec zlast(instance_id(), db(), key(), non_neg_integer()) ::
          {:ok, [{score(), binary()}]} | {:error, term()}
  def zlast(id, db, key, count) do
    with_single_command_read_tx(id, db, {:zlast, key, count})
  end

  @doc """
  Returns up to `count` member/score pairs after `member` in the sorted set.
  """
  @spec znext(instance_id(), db(), key(), binary(), non_neg_integer()) ::
          {:ok, [{score(), binary()}]} | {:error, term()}
  def znext(id, db, key, member, count) do
    with_single_command_read_tx(id, db, {:znext, key, member, count})
  end

  @doc """
  Returns up to `count` member/score pairs before `member` in the sorted set.
  """
  @spec zprev(instance_id(), db(), key(), binary(), non_neg_integer()) ::
          {:ok, [{score(), binary()}]} | {:error, term()}
  def zprev(id, db, key, member, count) do
    with_single_command_read_tx(id, db, {:zprev, key, member, count})
  end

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
  def read_tx(id, db, commands) when is_list(commands) do
    with_handle(id, :read_tx, [db, commands])
  end

  def read_tx(id, db, script) when is_binary(script) or is_reference(script) do
    with_handle(id, :read_tx, [db, script])
  end

  @doc """
  Compiles Lua source into an opaque resource for repeated reads on this node.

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

  # Helper for single read command - checks ready flag and calls Vdr.TS.read_tx directly
  defp with_single_command_read_tx(id, db, command) do
    case Vdr.Registry.lookup(id) do
      {:ok, %Vdr.Handle{handle_state: %{diverged: true}}} ->
        {:error, :diverged}

      {:ok, %Vdr.Handle{handle_state: %{ready: ready, ts_storage: ts_storage}}} ->
        if ready do
          case Vdr.TS.read_tx(ts_storage, db, [command]) do
            {:ok, [{:ok, _} = result]} -> result
            {:ok, [{:error, _} = error]} -> error
            {:error, _} = error -> error
          end
        else
          {:error, :not_ready}
        end

      :not_found ->
        {:error, :not_connected}
    end
  end
end
