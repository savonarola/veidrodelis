defmodule Vdr.Redis.Replica do
  @moduledoc """
  Redis replication client that connects to a Redis and receives
  replication stream via PSYNC.

  The replica manages a state machine for the replication protocol:
  1. Connect to Redis (TCP/SSL) or discover via Sentinel
  2. Send PING
  3. Authenticate (if password provided)
  4. Negotiate PSYNC
  5. Receive and parse RDB snapshot
  6. Receive stream of commands

  The replica uses an internal callback to apply snapshots and live commands.

  This module is a part of public API to allow users to implement their own replication handlers.
  However, be aware that the RDB snapshot parser currently skips data entries that are not
  related to string, list, set, sorted set or hash data types.

  `Vdr.Redis.Projection` applies snapshots and live commands to the in-memory store.

  ### Simple Logging Replica

  Example callback module that logs all replicated commands

  ```elixir
  defmodule LoggingCallback do
    @behaviour Vdr.Redis.Callback
    require Logger

    @impl Vdr.Redis.Callback
    def init(_opts) do
      {:ok, %{}}
    end

    @impl Vdr.Redis.Callback
    def handle_snapshot_start(state) do
      Logger.info("Replication started")
      {:ok, state}
    end

    @impl Vdr.Redis.Callback
    def handle_snapshot_end(state) do
      Logger.info("Command streaming started")
      {:ok, state}
    end

    @impl Vdr.Redis.Callback
    def handle_commands(state, replica_commands) do
      # Log each command as it arrives
      Enum.each(replica_commands, fn cmd ->
        Logger.debug("Received command: db=\#{cmd.db} cmd=\#{inspect(cmd.command)}")
      end)

      {:ok, state}
    end

    @impl Vdr.Redis.Callback
    def handle_call(state, _message) do
      {:reply, :ok, state}
    end

    @impl Vdr.Redis.Callback
    def handle_info(state, _message) do
      {:noreply, state}
    end

    @impl Vdr.Redis.Callback
    def handle_destroy(_state) do
      Logger.info("Replica shutting down")
      :ok
    end
  end

  # Start the logging replica
  {:ok, replica} = Vdr.Redis.Replica.start_link(
    host: "localhost",
    port: 6379,
    callback_module: LoggingCallback,
    callback_opts: %{}
  )
  ```

  """

  use GenServer
  require Logger

  alias Vdr.Redis.Parser
  alias Vdr.Redis.Projection
  alias Vdr.Redis.CommandFilter

  @default_port 6379
  @default_timeout 5000

  @type replica_state ::
          :init
          | :ping
          | :auth
          | :replconf_listening_port
          | :replconf_capa
          | :psync
          | :rdb_transfer
          | :diverged
          | :streaming

  # Client API

  @doc """
  Creates a child specification for the replica for running it under a supervisor.
  """
  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) do
    %{
      id: __MODULE__,
      start: {__MODULE__, :start_link, [opts]},
      type: :worker,
      restart: :permanent,
      shutdown: 5000
    }
  end

  @doc """
  Start a Redis replica client.

  ## Options

  ### Connection Options (mutually exclusive)

    * `:host` - Redis host (default: "localhost"). Cannot be used with `:sentinel`.
    * `:port` - Redis port (default: 6379). Cannot be used with `:sentinel`.
    * `:sentinel` - Sentinel configuration (keyword list). Cannot be used with `:host`/`:port`.
      Requires `:redix` dependency at runtime.
      * `:sentinels` - List of sentinel nodes (required), each with `:host` and `:port`
      * `:group` - Name of the primary group in sentinel (required)
      * `:role` - Server role to discover: `:primary` or `:replica` (default: `:primary`)
      * `:connect_opts` - Redix connection options for sentinel connections (optional).
        Supports all Redix options like `:timeout`, `:ssl`, `:password`, etc.
      * `:replica_connect_opts` - Redix connection options for discovered Redis server (optional).
        Supports all Redix options like `:username`, `:password`, `:ssl`, `:socket_opts`, etc.
      * `:host_map` - Mapping for translating sentinel-returned hostnames (helpful for testing).
        Can be a map or a function that takes a hostname and returns a new hostname.

  ### Redis Server Options (apply to direct connections only)

    * `:username` - Redis username for ACL authentication (default: nil). Not used with sentinel.
    * `:password` - Redis password (default: nil). Not used with sentinel.
    * `:ssl` - Use SSL/TLS for Redis connection (default: false). Not used with sentinel.
    * `:ssl_opts` - SSL options (default: []). Not used with sentinel.

  ### Callback Options

    * `:callback_module` - Internal replication callback module (required)
    * `:callback_opts` - Options for the callback module (required)

  ### Other Options

    * `:name` - GenServer name (optional)
    * `:reconnect` - Enable automatic reconnection (default: true)
    * `:reconnect_delay_ms` - Initial delay before reconnection in ms (default: 1000)
    * `:max_reconnect_delay_ms` - Maximum delay between reconnection attempts in ms (default: 30000)
    * `:ack_interval_ms` - Interval for sending periodic REPLCONF ACK to the primary in ms (default: 1000).
    * `:command_filter` - Command filter to apply to commands (default: none)

  ## Authentication

  For Redis 6+ ACL authentication, provide both `:username` and `:password`.
  For older Redis versions, provide only `:password`.

  ## Sentinel Support

  When using Redis Sentinel for high availability, provide the `:sentinel` option instead of
  `:host` and `:port`. The replica will:

  1. Query sentinels sequentially to discover the primary (or replica) address
  2. Connect to the discovered Redis server
  3. Verify the server role matches the expected role
  4. On reconnection, repeat the discovery process (automatically handling failovers)

  The `:role` option determines which type of server to discover:
  - `:primary` - Connect to the primary server (typical for replication)
  - `:replica` - Connect to a replica server (for read-only replication)

  ## Reconnection

  When enabled, the replica will automatically attempt to reconnect on connection failures
  or disconnects. It will use exponential backoff starting from `:reconnect_delay_ms` up to
  `:max_reconnect_delay_ms`. The replica will attempt partial resync (PSYNC) when possible
  to avoid full RDB transfer.

  When using Sentinel, the reconnection process includes rediscovery, allowing the replica
  to automatically adapt to failovers and topology changes.

  ## Examples

  ### Direct Connection

  Basic connection
  ```elixir
  opts = [
    host: "localhost",
    port: 6379,
    callback_module: MyCallback,
    callback_opts: %{}
  ]
  {:ok, replica} = Vdr.Redis.Replica.start_link(opts)
  ```

  With ACL authentication
  ```elixir
  opts = [
    host: "localhost",
    port: 6379,
    username: "myuser",
    password: "mypassword",
    callback_module: MyCallback,
    callback_opts: %{}
  ]
  {:ok, replica} = Vdr.Redis.Replica.start_link(opts)
  ```

  ### Sentinel Connection

  Connect to primary via sentinel
  ```elixir
  opts = [
    sentinel: [
      sentinels: [
        [host: "sentinel1", port: 26379],
        [host: "sentinel2", port: 26379],
        [host: "sentinel3", port: 26379]
      ],
      group: "myprimary",
      role: :primary,
      # Optional: Connection options for sentinel connections
      connect_opts: [timeout: 1000, ssl: true],
      # Optional: Connection options for replica connections
      replica_connect_opts: [password: "redis_password", ssl: true]
    ],
    callback_module: MyCallback,
    callback_opts: %{}
  ]
  {:ok, replica} = Vdr.Redis.Replica.start_link(opts)
  ```

  Connect to replica via sentinel
  ```elixir
  opts = [
    sentinel: [
      sentinels: [
        [host: "sentinel1", port: 26379],
        [host: "sentinel2", port: 26379],
        [host: "sentinel3", port: 26379]
      ],
      group: "myprimary",
      role: :replica,
      replica_connect_opts: [password: "redis_password"]
    ],
    callback_module: MyCallback,
    callback_opts: %{}
  ]
  {:ok, replica} = Vdr.Redis.Replica.start_link(opts)
  ```

  ## Returns

    * `{:ok, pid}` - Successfully started
    * `{:error, reason}` - Failed to start
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    {name, opts} = Keyword.pop(opts, :name)

    if name do
      GenServer.start_link(__MODULE__, opts, name: name)
    else
      GenServer.start_link(__MODULE__, opts)
    end
  end

  @doc """
  Stop the replica client.
  """
  @spec stop(GenServer.server()) :: :ok
  def stop(server) do
    GenServer.stop(server)
  end

  @doc """
  Get the current replication offset.
  """
  @spec get_offset(GenServer.server()) :: integer()
  def get_offset(server) do
    GenServer.call(server, :get_offset)
  end

  @doc """
  Get the current replication ID.
  """
  @spec get_replication_id(GenServer.server()) :: binary() | nil
  def get_replication_id(server) do
    GenServer.call(server, :get_replication_id)
  end

  @doc """
  Get the current callback state.
  """
  @spec get_callback_state(GenServer.server()) :: term()
  def get_callback_state(server) do
    GenServer.call(server, :get_callback_state)
  end

  @doc """
  Get the current replication state.
  """
  @spec get_replication_state(GenServer.server()) :: replica_state()
  def get_replication_state(server) do
    GenServer.call(server, :get_replication_state)
  end

  @doc """
  Get the host and port of the currently connected Redis server.

  Returns the actual host and port that the replica is connected to. For sentinel-based
  connections, this returns the discovered server address. For direct connections, this
  returns the configured host and port.

  ## Returns

    * `{:ok, {host, port}}` - The connected host (string) and port (integer)
    * `{:error, :not_connected}` - Replica is not currently connected
  """
  @spec connected_to(GenServer.server()) ::
          {:ok, {String.t(), non_neg_integer()}} | {:error, :not_connected}
  def connected_to(server) do
    GenServer.call(server, :connected_to)
  end

  @doc """
  Make a synchronous call to the replica's callback module.

  This will invoke the callback module's `handle_call/2` function with the provided
  message, allowing you to query or interact with the callback state.

  The call will only succeed if the replica is in a valid state (after replication
  has started but before termination). If called during initialization or after
  disconnection, it will return `{:error, :not_connected}`.

  ## Parameters

    * `server` - The replica GenServer PID or name
    * `message` - The message to pass to the callback's `handle_call/2`
    * `timeout` - The timeout for the call (default: 5000ms)

  ## Returns

    * `{:ok, reply}` - Success with reply from callback
    * `{:error, :not_implemented}` - Callback doesn't implement `handle_call/2`
    * `{:error, :not_connected}` - Replica not in valid state
    * `{:error, reason}` - Other error from callback
  """
  @spec call(GenServer.server(), term(), non_neg_integer()) :: {:ok, term()} | {:error, term()}
  def call(server, message, timeout \\ @default_timeout) do
    GenServer.call(server, {:callback_call, message}, timeout)
  end

  # Server callbacks

  @impl GenServer
  def init(opts) do
    vdr = Keyword.get(opts, :vdr)

    if vdr do
      Logger.metadata(vdr: vdr)
    end

    Logger.debug("Initializing replica")
    Process.flag(:trap_exit, true)

    sentinel_opts = Keyword.get(opts, :sentinel)

    if sentinel_opts do
      validate_sentinel_opts!(sentinel_opts)

      if Keyword.has_key?(opts, :host) or Keyword.has_key?(opts, :port) do
        raise ArgumentError, ":host or :port cannot be specified with :sentinel"
      end
    end

    callback_module = Keyword.get(opts, :callback_module)
    callback_opts = Keyword.get(opts, :callback_opts)

    case callback_module.init(callback_opts) do
      {:ok, callback_state} ->
        {callback_state, repl_id, offset, db} =
          case callback_state do
            %Projection{} -> Projection.restore(callback_state)
            _ -> {callback_state, nil, 0, 0}
          end

        state = %{
          # Instance identification
          vdr: vdr,
          # Callback state
          callback_module: callback_module,
          callback_state: callback_state,
          # Connection mode
          sentinel: sentinel_opts,
          connection_mode: if(sentinel_opts, do: :sentinel, else: :direct),
          # For direct connections
          host: Keyword.get(opts, :host, "localhost"),
          port: Keyword.get(opts, :port, @default_port),
          # For discovered connections (filled by sentinel)
          discovered_host: nil,
          discovered_port: nil,
          # Auth and SSL
          username: Keyword.get(opts, :username),
          password: Keyword.get(opts, :password),
          ssl: Keyword.get(opts, :ssl, false),
          ssl_opts: Keyword.get(opts, :ssl_opts, []),
          # Reconnection options
          reconnect_enabled: Keyword.get(opts, :reconnect, true),
          reconnect_delay_ms: Keyword.get(opts, :reconnect_delay_ms, 1000),
          max_reconnect_delay_ms: Keyword.get(opts, :max_reconnect_delay_ms, 30_000),
          current_reconnect_delay_ms: Keyword.get(opts, :reconnect_delay_ms, 1000),
          forced_resync_delay_ms: Keyword.get(opts, :reconnect_delay_ms, 1000),
          diverged: false,
          streaming_since: nil,
          # ACK options
          ack_interval_ms: Keyword.get(opts, :ack_interval_ms, 1000),
          ack_timer_ref: nil,
          # Reconnect timer (to cancel stale reconnect attempts)
          reconnect_timer_ref: nil,
          # Connection state
          socket: nil,
          transport: nil,
          # Replication state (preserved across reconnections)
          stream_db: db,
          replication_id: repl_id,
          replication_offset: offset,
          parsed_offset: offset,
          parsed_db: db,
          commit_interval: Keyword.get(opts, :commit_interval, 1),
          commit_timer: nil,
          # Rust replica parser handles all parsing (RDB + commands)
          replica_parser: nil,
          # Buffer for protocol messages before replication starts
          buffer: <<>>,
          state: :init,
          command_filter: Keyword.get(opts, :command_filter, %CommandFilter{})
        }

        # Start connection process asynchronously
        {:ok, state, {:continue, :connect}}

      {:error, reason} ->
        {:stop, {:init_failed, reason}}
    end
  end

  @impl GenServer
  def handle_continue(:connect, state) do
    case connect(state) do
      {:ok, new_state} ->
        # Reset reconnect delay on successful connection
        new_state = %{new_state | current_reconnect_delay_ms: state.reconnect_delay_ms}
        new_state = cancel_reconnect_timer(new_state)
        {:noreply, new_state}

      {:error, reason} ->
        schedule_reconnect({:connection_failed, reason}, state)
    end
  end

  @impl GenServer
  def handle_continue(:reconnect, state) do
    Logger.info("Attempting to reconnect...")
    handle_continue(:connect, state)
  end

  @impl GenServer
  def handle_call(:get_offset, _from, state) do
    {:reply, state.replication_offset, state}
  end

  def handle_call(:get_replication_id, _from, state) do
    {:reply, state.replication_id, state}
  end

  def handle_call(:get_callback_state, _from, state) do
    {:reply, state.callback_state, state}
  end

  def handle_call(:get_replication_state, _from, state) do
    {:reply, if(state.diverged, do: :diverged, else: replication_state(state)), state}
  end

  def handle_call(:connected_to, _from, state) do
    # Return discovered host/port if available (sentinel mode), otherwise configured host/port
    host = state.discovered_host || state.host
    port = state.discovered_port || state.port

    # Check if we have an active socket connection
    if state.socket != nil do
      {:reply, {:ok, {host, port}}, state}
    else
      {:reply, {:error, :not_connected}, state}
    end
  end

  def handle_call({:callback_call, message}, from, state) do
    case flush_pending(state) do
      {:ok, state} ->
        callback_call(message, state)

      {:resync, reason, state} ->
        GenServer.reply(from, {:error, :diverged})
        reconnect_diverged(state, reason)
    end
  end

  defp callback_call(message, state) do
    # Only allow calls when replica is in a valid state (after replication start)
    # Valid state is :replication (which handles both RDB and streaming)
    if state.state == :replication do
      case state.callback_module.handle_call(state.callback_state, message) do
        {:reply, reply, new_callback_state} ->
          {:reply, reply, %{state | callback_state: new_callback_state}}

        {:noreply, new_callback_state} ->
          {:noreply, %{state | callback_state: new_callback_state}}

        {:error, _} = error ->
          {:reply, error, state}
      end
    else
      {:reply, {:error, :not_connected}, state}
    end
  end

  @impl GenServer
  def handle_info({:tcp, socket, data}, %{socket: socket} = state) do
    handle_data(data, state)
  end

  def handle_info({:ssl, socket, data}, %{socket: socket} = state) do
    handle_data(data, state)
  end

  def handle_info({:tcp_closed, socket}, %{socket: socket} = state) do
    Logger.warning("Connection closed")
    handle_disconnect(state, :connection_closed)
  end

  def handle_info({:tcp_closed, _socket}, state) do
    Logger.warning("Connection closed (stale socket)")
    {:noreply, state}
  end

  def handle_info({:ssl_closed, socket}, %{socket: socket} = state) do
    Logger.warning("SSL connection closed")
    handle_disconnect(state, :ssl_connection_closed)
  end

  def handle_info({:ssl_closed, _socket}, state) do
    Logger.warning("SSL connection closed (stale socket)")
    {:noreply, state}
  end

  def handle_info({:tcp_error, socket, reason}, %{socket: socket} = state) do
    Logger.error("TCP error: #{inspect(reason)}")
    handle_disconnect(state, {:tcp_error, reason})
  end

  def handle_info({:ssl_error, socket, reason}, %{socket: socket} = state) do
    Logger.error("SSL error: #{inspect(reason)}")
    handle_disconnect(state, {:ssl_error, reason})
  end

  def handle_info(:reconnect_timeout, state) do
    if state.reconnect_timer_ref do
      {:noreply, %{state | reconnect_timer_ref: nil}, {:continue, :reconnect}}
    else
      # Stale timer message (timer was cancelled), ignore
      {:noreply, state}
    end
  end

  def handle_info({:timeout, timer, :commit}, %{commit_timer: timer} = state) do
    case flush_pending(%{state | commit_timer: nil}) do
      {:ok, state} -> {:noreply, state}
      {:resync, reason, state} -> reconnect_diverged(state, reason)
    end
  end

  def handle_info({:timeout, _, :commit}, state), do: {:noreply, state}

  def handle_info(:send_periodic_ack, state) do
    # Send REPLCONF ACK with current offset
    send_replconf_ack(state)

    # Schedule next ACK if still in streaming mode
    new_state = schedule_periodic_ack(state)
    {:noreply, new_state}
  end

  def handle_info(message, state) do
    case state.callback_module.handle_info(state.callback_state, message) do
      {:noreply, new_callback_state} ->
        {:noreply, %{state | callback_state: new_callback_state}}

      {:error, _reason} ->
        Logger.warning("Callback handle_info returned error for message: #{inspect(message)}")
        {:noreply, state}
    end
  end

  @impl GenServer
  def terminate(_reason, state) do
    cancel_ack_timer(state)

    case state.callback_module.handle_destroy(state.callback_state) do
      :ok ->
        Logger.debug("handle_destroy callback succeeded")

      {:error, reason} ->
        Logger.error("handle_destroy callback failed: #{inspect(reason)}")
    end

    if state.socket do
      transport_close(state.transport, state.socket)
    end

    :ok
  end

  defp replication_state(state) do
    if state.state == :replication && state.replica_parser do
      # Query the actual replication parser's state
      case Vdr.Redis.Nif.replica_state(state.replica_parser) do
        :streaming -> :streaming
        :reading_rdb -> :rdb_transfer
        :waiting_rdb -> :rdb_transfer
        _ -> state.state
      end
    else
      state.state
    end
  end

  defp handle_disconnect(state, {:full_resync, _, _} = reason), do: disconnect(state, reason)

  defp handle_disconnect(state, reason) do
    case flush_pending(state) do
      {:ok, state} -> disconnect(state, reason)
      {:resync, reason, state} -> reconnect_diverged(state, reason)
    end
  end

  defp disconnect(state, reason) do
    if state.socket do
      transport_close(state.transport, state.socket)
    end

    state = cancel_ack_timer(state)

    Logger.error("Replica disconnected: #{inspect(reason)}")

    new_state = %{
      state
      | socket: nil,
        streaming_since: nil,
        transport: nil,
        # Save replication state for potential partial resync
        replication_id:
          if(
            replication_state(state) != :rdb_transfer and not match?({:parse_failed, _}, reason),
            do: state.replication_id
          ),
        # Clear current replication state
        replica_parser: nil,
        buffer: <<>>,
        state: :init
    }

    schedule_reconnect(reason, new_state)
  end

  defp schedule_reconnect(reason, state) do
    if state.socket do
      transport_close(state.transport, state.socket)
    end

    state = cancel_reconnect_timer(state)

    if state.reconnect_enabled do
      Logger.info(
        "Will attempt to reconnect after #{state.current_reconnect_delay_ms}ms, reason: #{inspect(reason)}"
      )

      timer_ref = Process.send_after(self(), :reconnect_timeout, state.current_reconnect_delay_ms)

      # Calculate next delay with exponential backoff (capped at max)
      next_delay = min(state.current_reconnect_delay_ms * 2, state.max_reconnect_delay_ms)

      new_state = %{
        state
        | current_reconnect_delay_ms: next_delay,
          reconnect_timer_ref: timer_ref,
          buffer: <<>>,
          state: :init
      }

      {:noreply, new_state}
    else
      Logger.info("Reconnection disabled, stopping: #{inspect(reason)}")
      {:stop, reason, state}
    end
  end

  defp connect(%{connection_mode: :direct} = state) do
    connect_directly(state.host, state.port, state)
  end

  defp connect(%{connection_mode: :sentinel} = state) do
    discover_and_connect_via_sentinel(state)
  end

  defp discover_and_connect_via_sentinel(state) do
    group = state.sentinel[:group]
    Logger.info("Starting sentinel discovery for group: #{group}")

    case Vdr.Redis.SentinelConnector.discover_server(state.sentinel) do
      {:ok, {host, port}} ->
        Logger.info("Sentinel discovered server at #{host}:#{port}")
        state = %{state | discovered_host: host, discovered_port: port}
        connect_directly(host, port, state)

      {:error, reason} ->
        Logger.error("Sentinel discovery failed: #{inspect(reason)}")
        {:error, {:sentinel_discovery_failed, reason}}
    end
  end

  defp connect_directly(host, port, state) do
    transport = if state.ssl, do: :ssl, else: :tcp

    Logger.info("Connecting to #{host}:#{port} via #{transport}")

    case transport_connect(transport, host, port, state.ssl_opts) do
      {:ok, socket} ->
        Logger.info("Connected successfully")
        new_state = %{state | socket: socket, transport: transport}

        with :ok <- transport_setopts(transport, socket, active: :once),
             {:ok, _state} = result <- proceed_after_connect(new_state) do
          result
        else
          {:error, _reason} = error ->
            transport_close(transport, socket)
            error
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp proceed_after_connect(state) do
    # If password is provided, send AUTH first, then PING
    # Otherwise send PING directly
    if state.password do
      new_state = %{state | state: :auth}
      send_auth(new_state)
    else
      new_state = %{state | state: :ping}
      send_ping(new_state)
    end
  end

  defp send_ping(state) do
    Logger.debug("Sending PING")

    case transport_send(state.transport, state.socket, "*1\r\n$4\r\nPING\r\n") do
      :ok ->
        {:ok, %{state | state: :ping}}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp send_auth(state) do
    Logger.debug("Sending AUTH")

    # Support both ACL (username + password) and legacy (password only) authentication
    cmd =
      if state.username do
        username_len = byte_size(state.username)
        password_len = byte_size(state.password)

        "*3\r\n$4\r\nAUTH\r\n$#{username_len}\r\n#{state.username}\r\n$#{password_len}\r\n#{state.password}\r\n"
      else
        password_len = byte_size(state.password)
        "*2\r\n$4\r\nAUTH\r\n$#{password_len}\r\n#{state.password}\r\n"
      end

    case transport_send(state.transport, state.socket, cmd) do
      :ok ->
        {:ok, %{state | state: :auth}}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp send_replconf_listening_port(state) do
    Logger.debug("Sending REPLCONF listening-port")

    # Send a fake and invalid listening port
    cmd = "*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n$5\r\n99999\r\n"

    case transport_send(state.transport, state.socket, cmd) do
      :ok ->
        {:ok, %{state | state: :replconf_listening_port}}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp send_replconf_capa(state) do
    Logger.debug("Sending REPLCONF capa")

    # Announce capabilities: psync2
    cmd = "*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n"

    case transport_send(state.transport, state.socket, cmd) do
      :ok ->
        {:ok, %{state | state: :replconf_capa}}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp send_psync(state) do
    # Try partial resync if we have saved replication state
    {repl_id, repl_offset} =
      if state.replication_id do
        Logger.debug(
          "Sending PSYNC for partial resync (#{state.replication_id} #{state.replication_offset + 1})"
        )

        {state.replication_id, state.replication_offset + 1}
      else
        Logger.debug("Sending PSYNC for full sync")
        {"?", -1}
      end

    # Build PSYNC command
    repl_id_len = byte_size(repl_id)
    offset_str = Integer.to_string(repl_offset)
    offset_len = byte_size(offset_str)

    cmd =
      "*3\r\n$5\r\nPSYNC\r\n$#{repl_id_len}\r\n#{repl_id}\r\n$#{offset_len}\r\n#{offset_str}\r\n"

    case transport_send(state.transport, state.socket, cmd) do
      :ok ->
        {:ok, %{state | state: :psync}}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp send_replconf_ack(state) do
    if state.socket && state.transport && replication_state(state) == :streaming do
      offset = state.replication_offset
      offset_str = Integer.to_string(offset)
      offset_len = byte_size(offset_str)

      cmd = "*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n$#{offset_len}\r\n#{offset_str}\r\n"

      case transport_send(state.transport, state.socket, cmd) do
        :ok ->
          Logger.debug("Sent periodic REPLCONF ACK #{offset}")
          :ok

        {:error, reason} ->
          Logger.warning("Failed to send REPLCONF ACK: #{inspect(reason)}")
          :error
      end
    else
      Logger.debug("Skipped REPLCONF ACK - not in streaming mode")
      :ok
    end
  end

  defp schedule_periodic_ack(state) do
    state = cancel_ack_timer(state)

    # Schedule next ACK if interval is configured
    timer_ref = Process.send_after(self(), :send_periodic_ack, state.ack_interval_ms)
    %{state | ack_timer_ref: timer_ref}
  end

  defp cancel_ack_timer(state) do
    if state.ack_timer_ref do
      Process.cancel_timer(state.ack_timer_ref)
      %{state | ack_timer_ref: nil}
    else
      state
    end
  end

  defp cancel_reconnect_timer(state) do
    if state.reconnect_timer_ref do
      Process.cancel_timer(state.reconnect_timer_ref)
      %{state | reconnect_timer_ref: nil}
    else
      state
    end
  end

  defp handle_data(data, state) do
    # Before replication starts, accumulate metadata messages in buffer for protocol parsing
    # After replication starts, feed directly to the actual replication parser
    result =
      case state.state do
        :replication ->
          # After PSYNC, all data goes to the actual replication parser
          handle_replication_data(data, state)

        other ->
          ## Connection initialization state machine
          new_state = append_to_buffer(state, data)

          case other do
            :ping ->
              handle_ping_response(new_state)

            :auth ->
              handle_auth_response(new_state)

            :replconf_listening_port ->
              handle_replconf_response(new_state, :replconf_capa)

            :replconf_capa ->
              handle_replconf_response(new_state, :send_psync)

            :psync ->
              handle_psync_response(new_state)
          end
      end

    case result do
      {:noreply, state} ->
        case transport_setopts(state.transport, state.socket, active: :once) do
          :ok -> {:noreply, state}
          {:error, reason} -> handle_disconnect(state, reason)
        end

      {:reconnect, reason, state} ->
        handle_disconnect(state, reason)

      other ->
        other
    end
  end

  defp handle_ping_response(state) do
    case parse_simple_response(state) do
      {:ok, _response, new_state} ->
        Logger.debug("PING successful")

        # After PING, send REPLCONF
        case send_replconf_listening_port(new_state) do
          {:ok, new_state} -> {:noreply, new_state}
          {:error, reason} -> {:reconnect, {:replconf_failed, reason}, new_state}
        end

      :incomplete ->
        {:noreply, state}

      {:error, reason} ->
        {:reconnect, {:ping_failed, reason}, state}
    end
  end

  defp handle_auth_response(state) do
    case parse_simple_response(state) do
      {:ok, _response, new_state} ->
        Logger.debug("AUTH successful")

        # After AUTH, send PING
        case send_ping(new_state) do
          {:ok, new_state} -> {:noreply, new_state}
          {:error, reason} -> {:reconnect, {:ping_failed, reason}, new_state}
        end

      :incomplete ->
        {:noreply, state}

      {:error, reason} ->
        {:reconnect, {:auth_failed, reason}, state}
    end
  end

  defp handle_replconf_response(state, next_action) do
    case parse_simple_response(state) do
      {:ok, _response, new_state} ->
        Logger.debug("REPLCONF successful")

        case next_action do
          :replconf_capa ->
            case send_replconf_capa(new_state) do
              {:ok, new_state} -> {:noreply, new_state}
              {:error, reason} -> {:reconnect, {:replconf_failed, reason}, new_state}
            end

          :send_psync ->
            case send_psync(new_state) do
              {:ok, new_state} -> {:noreply, new_state}
              {:error, reason} -> {:reconnect, {:psync_failed, reason}, new_state}
            end
        end

      :incomplete ->
        {:noreply, state}

      {:error, reason} ->
        {:reconnect, {:replconf_failed, reason}, state}
    end
  end

  defp handle_psync_response(state) do
    # PSYNC response can be:
    # - +FULLRESYNC <replication_id> <offset>\r\n (full sync)
    # - +CONTINUE\r\n (partial resync accepted)
    case parse_psync_response(state) do
      :incomplete ->
        {:noreply, state}

      {:error, reason} ->
        Logger.error("PSYNC failed: #{inspect(reason)}, buffer: #{inspect(state.buffer)}")
        {:reconnect, {:psync_failed, reason}, state}

      {:ok, psync_completed} ->
        case handle_psync_completed(psync_completed) do
          {:ok, new_state} ->
            new_state = schedule_periodic_ack(new_state)

            # Feed rest of the buffered data to replica parser
            buffered_data = new_state.buffer

            if byte_size(buffered_data) > 0 do
              new_state = %{new_state | buffer: <<>>}
              handle_replication_data(buffered_data, new_state)
            else
              {:noreply, new_state}
            end

          {:error, reason} ->
            Logger.error("PSYNC failed: #{inspect(reason)}")
            {:stop, reason, state}
        end
    end
  end

  defp handle_psync_completed({:fullresync, replication_id, offset, state}) do
    Logger.info("PSYNC: FULLRESYNC #{replication_id} #{offset}")

    case state.callback_module.handle_snapshot_start(state.callback_state) do
      {:ok, updated_callback_state} ->
        Logger.info("handle_snapshot_start callback succeeded")
        # Create replica parser (handles both RDB and command streaming)

        replica_parser = Parser.create()

        new_state = %{
          state
          | callback_state: updated_callback_state,
            replication_id: replication_id,
            replication_offset: offset,
            parsed_offset: offset,
            parsed_db: 0,
            stream_db: 0,
            replica_parser: replica_parser,
            state: :replication
        }

        {:ok, new_state}

      {:error, reason} ->
        {:error, {:handle_snapshot_start_failed, reason}}
    end
  end

  defp handle_psync_completed({:continue, replication_id, state}) do
    Logger.info("PSYNC: CONTINUE - partial resync accepted")

    # Create parser in streaming mode (no RDB expected)
    replica_parser = Parser.create(rdb: false, db: state.stream_db)

    new_state = %{
      state
      | replication_id: replication_id,
        streaming_since: System.monotonic_time(:millisecond),
        replica_parser: replica_parser,
        state: :replication
    }

    {:ok, new_state}
  end

  # Handle replication data using Rust replica parser
  defp handle_replication_data(data, state) do
    case Parser.data(state.replica_parser, data) do
      {:ok, commands, new_replica_parser, flags} ->
        case apply_batch(commands, flags, state) do
          {:ok, updated} ->
            updated = %{
              updated
              | replica_parser: new_replica_parser,
                parsed_offset: updated.parsed_offset + flags.stream_bytes,
                parsed_db: flags.current_db
            }

            ack = flags.ping or flags.replconf_getack

            case schedule_commit(updated, ack) do
              {:ok, updated} ->
                if ack, do: send_replconf_ack(updated)
                {:noreply, updated}

              {:resync, reason, updated} ->
                force_resync(updated, reason)
            end

          {:resync, reason, updated} ->
            force_resync(updated, reason)

          {:error, reason} ->
            {:stop, reason, state}
        end

      {:error, reason} ->
        Logger.error(
          "Replica parser error: #{inspect(reason)}, parser_state: #{inspect(Vdr.Redis.Nif.replica_state(state.replica_parser))}"
        )

        {:reconnect, {:parse_failed, reason}, state}
    end
  end

  defp schedule_commit(
         %{callback_state: %Projection{storage: %{identity: identity, ready: false}}} = state,
         _
       )
       when not is_nil(identity),
       do: flush_pending(state)

  defp schedule_commit(
         %{callback_state: %Projection{storage: %{pending: [_ | _]}}} = state,
         false
       ) do
    timer = state.commit_timer || :erlang.start_timer(state.commit_interval, self(), :commit)
    {:ok, %{state | commit_timer: timer}}
  end

  defp schedule_commit(state, _), do: flush_pending(state)

  defp flush_pending(state) do
    if state.commit_timer, do: Process.cancel_timer(state.commit_timer)
    state = %{state | commit_timer: nil}

    case state.callback_state do
      %Projection{storage: %{identity: identity}} = projection when not is_nil(identity) ->
        if projection.storage.pending == [] and not projection.storage.publishing and
             state.parsed_offset == state.replication_offset do
          advance_offset(state)
        else
          case Projection.persist(
                 projection,
                 state.replication_id,
                 state.parsed_offset,
                 state.parsed_db
               ) do
            {:ok, projection} ->
              advance_offset(%{state | callback_state: projection})

            {:resync, reason, projection} ->
              {:resync, reason, %{state | callback_state: projection}}
          end
        end

      %Projection{} = projection ->
        case Projection.commit(projection) do
          {:ok, projection} ->
            # PSYNC CONTINUE retains an open MULTI buffer and its selected DB.
            advance_offset(%{state | callback_state: projection})

          {:resync, reason, projection} ->
            {:resync, reason, %{state | callback_state: projection}}
        end

      _ ->
        advance_offset(state)
    end
  end

  defp advance_offset(state) do
    {:ok, %{state | replication_offset: state.parsed_offset, stream_db: state.parsed_db}}
  end

  defp reconnect_diverged(state, reason) do
    {:reconnect, reason, state} = force_resync(state, reason)
    disconnect(state, reason)
  end

  defp force_resync(updated, reason) do
    if updated.commit_timer, do: Process.cancel_timer(updated.commit_timer)

    stable =
      updated.streaming_since != nil and
        System.monotonic_time(:millisecond) - updated.streaming_since >=
          updated.max_reconnect_delay_ms

    delay =
      if stable, do: updated.reconnect_delay_ms, else: updated.forced_resync_delay_ms

    if match?({:divergence, _}, reason) do
      {:divergence, metadata} = reason

      :telemetry.execute(
        [:veidrodelis, :divergence],
        %{count: 1},
        Map.put(metadata, :resync_delay_ms, delay)
      )
    end

    updated = %{
      updated
      | replication_id: nil,
        commit_timer: nil,
        diverged: true,
        current_reconnect_delay_ms: delay,
        forced_resync_delay_ms: min(delay * 2, updated.max_reconnect_delay_ms)
    }

    {:reconnect, {:full_resync, reason, delay_ms: delay}, updated}
  end

  defp apply_batch(commands, %{streaming_started: true, snapshot_commands: count}, state) do
    {snapshot, live} = Enum.split(commands, count)

    with {:ok, state} <- apply_commands(snapshot, state),
         {:ok, state} <- start_streaming(state) do
      apply_commands(live, state)
    end
  end

  defp apply_batch(commands, _flags, state), do: apply_commands(commands, state)

  defp apply_commands(commands, state) do
    case process_commands(commands, state) do
      {:ok, state} -> {:ok, state}
      {:resync, _, _} = resync -> resync
      {:error, reason} -> {:error, {:callback_failed, reason}}
    end
  end

  # Called once the snapshot is fully applied, before any live command.
  defp start_streaming(state) do
    case state.callback_module.handle_snapshot_end(state.callback_state) do
      {:ok, callback_state} ->
        Logger.info("handle_snapshot_end callback succeeded")

        {:ok,
         %{
           state
           | callback_state: callback_state,
             diverged: false,
             streaming_since: System.monotonic_time(:millisecond)
         }}

      {:error, reason} ->
        Logger.error("handle_snapshot_end callback failed: #{inspect(reason)}")
        {:error, {:handle_snapshot_end_failed, reason}}
    end
  end

  defp process_commands([], state), do: {:ok, state}

  defp process_commands(commands, state) do
    replica_commands =
      for {db, command, raw_command, affected_keys} <- commands do
        %Vdr.Redis.ReplicaCommand{
          db: db,
          command: command,
          raw_command: raw_command,
          affected_keys: affected_keys,
          context: %{}
        }
      end

    command_filter = state.command_filter

    filtered_replica_commands = CommandFilter.apply_pre(command_filter, replica_commands)
    result = do_process_commands(filtered_replica_commands, state)

    filter_result =
      case result do
        {:ok, _} -> :ok
        {:resync, reason, _} -> {:error, reason}
        {:error, _} = error -> error
      end

    :ok = CommandFilter.apply_post(command_filter, filtered_replica_commands, filter_result)
    result
  end

  # Process commands from replica parser through callback
  defp do_process_commands([], state) do
    {:ok, state}
  end

  defp do_process_commands(replica_commands, state) do
    case state.callback_module.handle_commands(state.callback_state, replica_commands) do
      {:resync, reason, callback_state} ->
        {:resync, reason, %{state | callback_state: callback_state}}

      {:ok, new_callback_state} ->
        {:ok, %{state | callback_state: new_callback_state}}

      {:error, reason} ->
        Logger.error("Callback error: #{inspect(reason)}")
        {:error, reason}
    end
  end

  # Buffer management helpers

  defp append_to_buffer(state, data) do
    %{state | buffer: <<state.buffer::binary, data::binary>>}
  end

  # RESP protocol parsers (work with state containing iolist buffer)

  defp parse_simple_response(state) do
    case state.buffer do
      ## Redis sends "\r\n" or bare "\n" as some kind of pings
      <<"\r"::binary, rest::binary>> ->
        new_state = %{state | buffer: rest}
        parse_simple_response(new_state)

      <<"\n"::binary, rest::binary>> ->
        new_state = %{state | buffer: rest}
        parse_simple_response(new_state)

      <<"+"::binary, _::binary>> ->
        case :binary.split(state.buffer, "\r\n") do
          [<<"+"::binary, response::binary>>, rest] ->
            new_state = %{state | buffer: rest}

            {:ok, response, new_state}

          _ ->
            :incomplete
        end

      <<"-"::binary, _::binary>> ->
        case :binary.split(state.buffer, "\r\n") do
          [<<"-"::binary, error::binary>>, _rest] ->
            {:error, {:redis_error, error}}

          _ ->
            :incomplete
        end

      _ ->
        :incomplete
    end
  end

  defp parse_psync_response(state) do
    case parse_simple_response(state) do
      {:ok, "FULLRESYNC " <> params, state} ->
        with [id, offset_str] when id != "" <- :binary.split(params, " "),
             {offset, ""} when offset >= 0 <- Integer.parse(offset_str) do
          {:ok, {:fullresync, id, offset, state}}
        else
          _ -> {:error, :invalid_fullresync}
        end

      {:ok, "CONTINUE", %{replication_id: id} = state} when is_binary(id) ->
        {:ok, {:continue, id, state}}

      {:ok, "CONTINUE " <> id, state} when id != "" and is_binary(state.replication_id) ->
        {:ok, {:continue, id, state}}

      {:ok, _, _} ->
        {:error, :invalid_psync_response}

      other ->
        other
    end
  end

  # Sentinel configuration validation

  defp validate_sentinel_opts!(opts) do
    unless Keyword.has_key?(opts, :sentinels) do
      raise ArgumentError, "sentinel :sentinels list is required"
    end

    unless Keyword.has_key?(opts, :group) do
      raise ArgumentError, "sentinel :group is required"
    end

    sentinels = Keyword.get(opts, :sentinels)

    unless is_list(sentinels) and length(sentinels) > 0 do
      raise ArgumentError, "sentinel :sentinels must be a non-empty list"
    end

    # Validate each sentinel
    Enum.each(sentinels, fn sentinel ->
      unless is_list(sentinel) do
        raise ArgumentError, "each sentinel must be a keyword list"
      end

      unless Keyword.has_key?(sentinel, :host) and Keyword.has_key?(sentinel, :port) do
        raise ArgumentError, "each sentinel must have :host and :port"
      end
    end)

    # Validate role if provided
    role = Keyword.get(opts, :role, :primary)

    unless role in [:primary, :replica] do
      raise ArgumentError, "sentinel :role must be :primary or :replica"
    end

    :ok
  end

  # Transport abstraction

  defp transport_connect(:tcp, host, port, _opts) do
    host_charlist = String.to_charlist(host)
    :gen_tcp.connect(host_charlist, port, [:binary, active: false], @default_timeout)
  end

  defp transport_connect(:ssl, host, port, ssl_opts) do
    host_charlist = String.to_charlist(host)

    {peer, defaults} =
      case :inet.parse_address(host_charlist) do
        {:ok, ip} -> {ip, []}
        {:error, _} -> {host_charlist, [server_name_indication: host_charlist]}
      end

    opts =
      defaults
      |> Keyword.merge(
        active: false,
        verify: :verify_peer,
        customize_hostname_check: [match_fun: :public_key.pkix_verify_hostname_match_fun(:https)]
      )
      |> Keyword.merge(ssl_opts)

    with {:ok, opts} <- system_trust(opts) do
      :ssl.connect(peer, port, [:binary | opts], @default_timeout)
    end
  end

  defp system_trust(opts) do
    if opts[:verify] == :verify_peer and not Keyword.has_key?(opts, :cacertfile) and
         not Keyword.has_key?(opts, :cacerts) do
      try do
        {:ok, Keyword.put(opts, :cacerts, :public_key.cacerts_get())}
      catch
        :error, reason -> {:error, {:no_system_cacerts, reason}}
      end
    else
      {:ok, opts}
    end
  end

  defp transport_send(:tcp, socket, data), do: :gen_tcp.send(socket, data)
  defp transport_send(:ssl, socket, data), do: :ssl.send(socket, data)

  defp transport_close(:tcp, socket), do: :gen_tcp.close(socket)
  defp transport_close(:ssl, socket), do: :ssl.close(socket)

  defp transport_setopts(:tcp, socket, opts), do: :inet.setopts(socket, opts)
  defp transport_setopts(:ssl, socket, opts), do: :ssl.setopts(socket, opts)
end
