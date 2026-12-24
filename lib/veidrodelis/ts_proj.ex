defmodule Vdr.TSProj do
  @moduledoc """
  Manage projection storage, publication, commits and watches.
  The Redis stream callback also tracks `MULTI` and `EXEC` boundaries.
  """

  require Logger

  @behaviour Vdr.RedisStream.Callback

  defstruct [
    :ts_storage,
    :id,
    :backend,
    :new_ts_storage,
    :ready,
    :tx_buffer,
    :in_transaction,
    :transaction_limit,
    :transaction_size,
    :on_write_error,
    :lua_opts,
    :watch,
    :monitors,
    pending: [],
    buffered: false
  ]

  @type key :: binary()
  @type value :: binary()

  @type t :: %__MODULE__{
          backend: Veidrodelis.backend(),
          ts_storage: reference(),
          id: term(),
          new_ts_storage: reference() | nil,
          ready: boolean(),
          tx_buffer: list(),
          in_transaction: boolean(),
          watch: Vdr.TS.Watch.t(),
          monitors: %{pid() => reference()}
        }

  def start_link(opts) do
    id = Keyword.fetch!(opts, :id)
    policy = Keyword.get(opts, :on_write_error, :resync)
    limit = Keyword.get(opts, :transaction_limit, 100_000)
    unless policy in [:log, :resync], do: raise(ArgumentError, "invalid on_write_error")

    unless is_integer(limit) and limit > 0,
      do: raise(ArgumentError, "transaction_limit must be positive")

    lua_opts = Keyword.take(opts, [:lua_instruction_limit, :lua_memory_limit])
    Vdr.TS.lua_limits(lua_opts)

    redis_opts =
      Keyword.take(opts, [
        :host,
        :port,
        :sentinel,
        :username,
        :password,
        :ssl,
        :ssl_opts,
        :reconnect,
        :reconnect_delay_ms,
        :max_reconnect_delay_ms,
        :command_filter,
        :ack_interval_ms
      ])

    callback_opts = [id: id, on_write_error: policy, transaction_limit: limit, lua_opts: lua_opts]
    callback_module = __MODULE__

    replica_opts =
      [
        commit_interval: Vdr.TS.Committer.interval(opts),
        callback_module: callback_module,
        callback_opts: callback_opts,
        vdr: id
      ] ++ redis_opts

    Vdr.RedisStream.Replica.start_link(replica_opts)
  end

  @impl Vdr.RedisStream.Callback
  def init(opts) do
    id = Keyword.fetch!(opts, :id)
    Logger.metadata(vdr: id)
    policy = Keyword.get(opts, :on_write_error, :resync)
    limit = Keyword.get(opts, :transaction_limit, 100_000)

    state = %{
      initialize_state(id, Keyword.get(opts, :lua_opts, []))
      | backend: Keyword.get(opts, :backend, :redis),
        on_write_error: policy,
        transaction_limit: limit,
        transaction_size: 0
    }

    with :ok <- register(state, false), do: {:ok, state}
  end

  defp register(state, diverged) do
    Vdr.Registry.register(self(), state.id, %Vdr.Handle{
      backend: state.backend,
      callback_module: __MODULE__,
      handle_state: %{
        pid: self(),
        ts_storage: state.ts_storage,
        ready: state.ready,
        diverged: diverged
      },
      pid: self()
    })
  end

  @impl Vdr.RedisStream.Callback
  def handle_replication_start(state), do: begin_rebuild(state)

  @impl Vdr.RedisStream.Callback
  def handle_streaming_start(state), do: declare_ready(state)

  @doc "Return the readiness of the store receiving writes."
  def build_status(%{new_ts_storage: nil, ready: true}), do: :ready
  def build_status(_), do: :initializing

  @doc "Switch readers to the completed store and notify watchers once."
  def declare_ready(%{new_ts_storage: nil, ready: true} = state), do: {:ok, state}

  def declare_ready(%{new_ts_storage: store} = state) when not is_nil(store) do
    new_state = %{state | ts_storage: state.new_ts_storage, new_ts_storage: nil, ready: true}

    :ok = register(new_state, false)

    Enum.each(Vdr.TS.Watch.all_watchers(new_state.watch), fn {pid, ref} ->
      send(pid, {ref, %Vdr.WatchEvent.Init{}})
    end)

    {:ok, new_state}
  end

  @impl Vdr.RedisStream.Callback
  def handle_commands(%__MODULE__{} = state, commands) when is_list(commands) do
    process_commands(commands, state)
  end

  defp process_commands([], %{in_transaction: true} = state), do: {:ok, state}
  defp process_commands([], state), do: flush_tx_buffer(state)

  defp process_commands([%{command: {:multi}} | rest], state) do
    with {:ok, state} <- flush_tx_buffer(state) do
      process_commands(rest, %{state | in_transaction: true, transaction_size: 0})
    end
  end

  defp process_commands([%{command: {:exec}} | rest], state) do
    with {:ok, state} <- flush_tx_buffer(state) do
      process_commands(rest, %{state | in_transaction: false, transaction_size: 0})
    end
  end

  defp process_commands([%{db: db, command: cmd} | rest], state) do
    if state.in_transaction and state.transaction_size >= state.transaction_limit do
      with {:ok, state} <- commit(state) do
        request_resync(state, {:divergence, failure_metadata(db, cmd, :transaction_limit)})
      end
    else
      size = if state.in_transaction, do: state.transaction_size + 1, else: 0

      process_commands(rest, %{
        state
        | tx_buffer: [{db, cmd} | state.tx_buffer],
          transaction_size: size
      })
    end
  end

  defp request_resync(state, reason) do
    :ok = register(%{state | ready: false}, true)

    {:resync, reason,
     %{state | ready: false, tx_buffer: [], in_transaction: false, transaction_size: 0}}
  end

  @doc "Block reads from a failed projection until a replacement is ready."
  def invalidate(state) do
    state = %{state | ready: false, pending: [], new_ts_storage: nil}
    :ok = register(state, true)
    state
  end

  @doc "Apply one callback's operations to the store receiving writes."
  def project(state, []), do: {:ok, state}
  def project(%{new_ts_storage: nil, buffered: true} = state, ops), do: stage(state, ops)

  def project(state, ops) do
    storage = state.new_ts_storage || state.ts_storage
    projected_results(ops, Vdr.TS.tx(storage, ops, true), state)
  end

  # A failed transaction invalidates the store. Suppress updates for earlier commands.
  defp projected_results(ops, results, %{backend: backend} = state)
       when backend != :redis and is_list(results) do
    if Enum.all?(results, &match?({:ok, _}, &1)) do
      process_tx_results(ops, :ok, state)
    else
      request_resync(state, :write_failed)
    end
  end

  defp projected_results(ops, results, state), do: process_tx_results(ops, results, state)

  @impl Vdr.RedisStream.Callback
  def handle_call(%__MODULE__{} = state, {:watch, pid, db, key, ref}) do
    case Vdr.TS.Watch.add(state.watch, pid, db, key, ref) do
      {:ok, new_watch} ->
        {:reply, :ok, put_watch_and_monitor(state, new_watch, pid)}

      {:error, reason} ->
        {:reply, {:error, reason}, state}
    end
  end

  def handle_call(%__MODULE__{} = state, {:watch_prefix, pid, db, prefix, ref}) do
    case Vdr.TS.Watch.add_prefix(state.watch, pid, db, prefix, ref) do
      {:ok, new_watch} ->
        {:reply, :ok, put_watch_and_monitor(state, new_watch, pid)}

      {:error, reason} ->
        {:reply, {:error, reason}, state}
    end
  end

  def handle_call(%__MODULE__{} = state, {:unwatch, pid, db, key}) do
    state.watch
    |> Vdr.TS.Watch.delete(pid, db, key)
    |> handle_unwatch(state, pid)
  end

  def handle_call(%__MODULE__{} = state, {:unwatch_prefix, pid, db, prefix}) do
    state.watch
    |> Vdr.TS.Watch.delete_prefix(pid, db, prefix)
    |> handle_unwatch(state, pid)
  end

  def handle_call(%__MODULE__{} = state, _message) do
    {:reply, {:error, :not_implemented}, state}
  end

  # Replies `{:ok, ref}` when the caller may drop pending `{ref, _}` events.
  # All events for the deleted watch were sent before this reply, so they are
  # already in the caller's mailbox. Replies `:ok` when another watch of the
  # caller uses the same ref, because dropping would lose its events.
  defp handle_unwatch({:ok, new_watch, remaining, ref}, state, pid) do
    monitors =
      if remaining == 0 do
        # Last watch for this pid - demonitor
        case Map.get(state.monitors, pid) do
          nil -> :ok
          monitor_ref -> Process.demonitor(monitor_ref, [:flush])
        end

        Map.delete(state.monitors, pid)
      else
        state.monitors
      end

    reply = if Vdr.TS.Watch.ref_in_use?(new_watch, pid, ref), do: :ok, else: {:ok, ref}
    {:reply, reply, %{state | watch: new_watch, monitors: monitors}}
  end

  defp handle_unwatch({:error, reason}, state, _pid) do
    {:reply, {:error, reason}, state}
  end

  @impl Vdr.RedisStream.Callback
  def handle_info(%__MODULE__{} = state, {:DOWN, _ref, :process, pid, _reason}) do
    # Remove all watches for the crashed process
    new_watch = Vdr.TS.Watch.delete_all(state.watch, pid)
    new_monitors = Map.delete(state.monitors, pid)
    new_state = %{state | watch: new_watch, monitors: new_monitors}
    {:noreply, new_state}
  end

  def handle_info(%__MODULE__{} = state, _message) do
    # Ignore other messages
    {:noreply, state}
  end

  @impl Vdr.RedisStream.Callback
  def handle_destroy(%__MODULE__{ts_storage: ts_storage, new_ts_storage: new_ts_storage}) do
    # Clean up TS storage
    if ts_storage, do: Vdr.TS.destroy(ts_storage)
    if new_ts_storage, do: Vdr.TS.destroy(new_ts_storage)
    :ok
  end

  def handle_destroy(_state) do
    :ok
  end

  # Private functions

  defp put_watch_and_monitor(%__MODULE__{} = state, new_watch, pid) do
    # Monitor the process if not already monitored
    new_monitors =
      if Map.has_key?(state.monitors, pid) do
        state.monitors
      else
        monitor_ref = Process.monitor(pid)
        Map.put(state.monitors, pid, monitor_ref)
      end

    %{state | watch: new_watch, monitors: new_monitors}
  end

  defp initialize_state(id, lua_opts) do
    %__MODULE__{
      id: id,
      lua_opts: lua_opts,
      ts_storage: Vdr.TS.create(lua_opts),
      new_ts_storage: nil,
      ready: false,
      tx_buffer: [],
      in_transaction: false,
      watch: Vdr.TS.Watch.create(),
      monitors: %{}
    }
  end

  @doc "Create an empty replacement store while retaining the current store for readers."
  def begin_rebuild(%__MODULE__{} = state) do
    # Create new_ts_storage for incoming RDB data
    # Keep current ts_storage for serving reads during RDB transfer
    # Keep ready flag as-is (true after first sync, false initially)
    # Clear any ongoing transaction on reconnection
    new_state = %{
      state
      | new_ts_storage: Vdr.TS.create(state.lua_opts),
        pending: [],
        transaction_size: 0,
        tx_buffer: [],
        in_transaction: false
    }

    # Registry is already registered in init, no need to re-register
    {:ok, new_state}
  end

  @spec read_tx(
          %{ts_storage: reference(), ready: boolean()},
          non_neg_integer(),
          [tuple()] | binary() | Veidrodelis.lua_compiled_script()
        ) ::
          {:ok, [term()]} | {:error, term()}
  def read_tx(%{diverged: true}, _, _), do: {:error, :diverged}

  def read_tx(%{ready: ready, ts_storage: ts_storage}, db, commands_or_script)
      when is_list(commands_or_script) or is_binary(commands_or_script) or
             is_reference(commands_or_script) do
    if ready do
      Vdr.TS.read_tx(ts_storage, db, commands_or_script)
    else
      {:error, :not_ready}
    end
  end

  @spec lua_load(%{ts_storage: reference()}, binary()) ::
          {:ok, Veidrodelis.lua_compiled_script()} | {:error, term()}
  def lua_load(%{ts_storage: ts_storage}, script) when is_binary(script) do
    Vdr.TS.lua_load(ts_storage, script)
  end

  # Convert command tuple to final format for NIF
  # Commands are already in tuple format from CommandParser, just wrap with db
  defp convert_command(_db, {:flushall}), do: {0, {:flushall}}
  defp convert_command(_db, {:swapdb, db1, db2}), do: {0, {:swapdb, db1, db2}}
  # The primary propagates HDEL when a hash field expires.
  defp convert_command(_db, {:hpexpireat, _, _, _, _}), do: nil
  defp convert_command(_db, {:hpersist, _, _}), do: nil

  defp convert_command(_db, {:ignored, _}), do: nil
  defp convert_command(db, command) when is_tuple(command), do: {db, command}
  defp convert_command(_db, _command), do: nil

  # Transaction helper functions

  defp flush_tx_buffer(%__MODULE__{tx_buffer: []} = state), do: {:ok, state}

  defp flush_tx_buffer(%__MODULE__{tx_buffer: buffer} = state) do
    # Reverse the buffer since we prepended commands
    commands = Enum.reverse(buffer)

    # Determine which storage to write to
    ts_storage =
      if state.new_ts_storage do
        state.new_ts_storage
      else
        state.ts_storage
      end

    # Convert all commands to tuple format, filtering out unsupported ones
    cmd_tuples =
      commands
      |> Enum.map(fn {db, command} -> convert_command(db, command) end)
      |> Enum.reject(&is_nil/1)

    state = %{state | tx_buffer: []}

    cond do
      cmd_tuples == [] ->
        {:ok, state}

      state.buffered and is_nil(state.new_ts_storage) ->
        stage(state, cmd_tuples)

      true ->
        results = Vdr.TS.tx(ts_storage, cmd_tuples, state.on_write_error == :resync)
        process_tx_results(cmd_tuples, results, state)
    end
  end

  defp stage(state, commands) do
    case Vdr.TS.stage(state.ts_storage, 0, commands, state.on_write_error == :resync) do
      {:ok, ticket, full} ->
        state = %{state | pending: [{ticket, commands} | state.pending]}
        if full, do: commit(state), else: {:ok, state}

      {:full, nil, _} ->
        with {:ok, state} <- commit(state), do: stage(state, commands)
    end
  end

  @doc "Commit staged writes and notify watchers after checking their results."
  def commit(%{pending: []} = state), do: {:ok, state}

  def commit(state) do
    Vdr.TS.commit(state.ts_storage)

    Enum.reduce_while(Enum.reverse(state.pending), {:ok, %{state | pending: []}}, fn
      {ticket, commands}, {:ok, state} ->
        case projected_results(commands, Vdr.TS.ticket_result(ticket), state) do
          {:ok, _} = ok -> {:cont, ok}
          error -> {:halt, error}
        end
    end)
  end

  defp process_tx_results(commands, :ok, state) do
    if map_size(state.monitors) > 0 do
      Enum.each(commands, fn {db, cmd} ->
        notify_watchers(state, db, cmd, extract_affected_keys_for_notification(cmd))
      end)
    end

    {:ok, state}
  end

  defp process_tx_results([], [], state), do: {:ok, state}

  defp process_tx_results([{db, cmd} | commands], [{:ok, _} | results], state) do
    if map_size(state.monitors) > 0 do
      notify_watchers(state, db, cmd, extract_affected_keys_for_notification(cmd))
    end

    process_tx_results(commands, results, state)
  end

  defp process_tx_results([{db, cmd} | commands], [{:error, reason} | results], state) do
    metadata = failure_metadata(db, cmd, reason)

    if state.on_write_error == :resync do
      request_resync(state, {:divergence, metadata})
    else
      Logger.error("Replicated write failed: #{inspect(metadata)}")

      :telemetry.execute(
        [:veidrodelis, :divergence],
        %{count: 1},
        Map.put(metadata, :resync_delay_ms, nil)
      )

      process_tx_results(commands, results, state)
    end
  end

  defp failure_metadata(db, {:generic, [name | args]}, reason) do
    name = String.upcase(name, :ascii)

    keys =
      case {name, args} do
        {cmd, [key | _]} when cmd in ~w(RESTORE PFADD) -> [key]
        {cmd, keys} when cmd in ~w(PFMERGE PFCOUNT) -> keys
        {"GEOSEARCHSTORE", [dest, src | _]} -> [dest, src]
        {cmd, [key | _]} when cmd in ~w(SORT GEORADIUS) -> [key]
        _ -> []
      end

    %{db: db, command: name, keys: keys, reason: reason}
  end

  defp failure_metadata(db, command, reason)
       when is_tuple(command) and is_atom(elem(command, 0)) do
    %{
      db: db,
      command: command |> elem(0) |> Atom.to_string() |> String.upcase(),
      keys: Enum.filter(extract_affected_keys_for_notification(command), &is_binary/1),
      reason: reason
    }
  end

  defp failure_metadata(db, _, reason),
    do: %{db: db, command: "INVALID", keys: [], reason: reason}

  # Extract affected keys for watch notifications (for commands from tx_buffer)
  defp extract_affected_keys_for_notification(command) do
    case command do
      # Multiple keys
      {:del, keys} when is_list(keys) ->
        keys

      {:bitop, _, dest, sources} when is_list(sources) ->
        [dest | sources]

      {cmd, pairs} when cmd in [:mset, :msetex, :msetnx] and is_list(pairs) ->
        for {key, _} <- pairs, do: key

      # Source/destination commands
      {:rpoplpush, src, dest} ->
        [src, dest]

      {:lmove, src, dest, _wherefrom, _whereto} ->
        [src, dest]

      {:rename, old_key, new_key} ->
        [old_key, new_key]

      {:renamenx, old_key, new_key} ->
        [old_key, new_key]

      {:smove, src, dest, _member} ->
        [src, dest]

      {:copy, src, dest, _replace} ->
        [src, dest]

      {:copy, src, dest, _replace, _db} ->
        [src, dest]

      # Store commands (affect destination + sources)
      {cmd, dest, keys}
      when cmd in [:sunionstore, :sinterstore, :sdiffstore, :zdiffstore] and is_list(keys) ->
        [dest | keys]

      {cmd, dest, keys, _, _} when cmd in [:zunionstore, :zinterstore] and is_list(keys) ->
        [dest | keys]

      {:zrangestore, dest, src, _min, _max, _opts} ->
        [dest, src]

      # Single key commands - extract first element as key
      {_cmd, key} when is_binary(key) ->
        [key]

      {_cmd, key, _} when is_binary(key) ->
        [key]

      {_cmd, key, _, _} when is_binary(key) ->
        [key]

      {_cmd, key, _, _, _} when is_binary(key) ->
        [key]

      # Catch-all for commands we don't track
      _ ->
        []
    end
  end

  # Notify all watchers of a command
  defp notify_watchers(state, db, command, affected_keys) do
    # Only notify in streaming mode (not during RDB transfer)
    if state.ready and is_nil(state.new_ts_storage) do
      case command do
        # FLUSHALL affects all databases - notify all watchers
        {:flushall} ->
          state.watch
          |> Vdr.TS.Watch.all_watchers()
          |> Enum.each(fn {pid, ref} ->
            send(pid, {ref, %Vdr.WatchEvent.Update{command: command, db: db}})
          end)

        # FLUSHDB affects a specific database - notify all watchers in that db
        {:flushdb} ->
          state.watch
          |> Vdr.TS.Watch.lookup_by_db(db)
          |> Enum.each(fn {ref, pid} ->
            send(pid, {ref, %Vdr.WatchEvent.Update{command: command, db: db}})
          end)

        # SWAPDB affects two databases - notify watchers in both
        {:swapdb, db1, db2} ->
          [db1, db2]
          |> Enum.flat_map(fn key_db ->
            Enum.map(Vdr.TS.Watch.lookup_by_db(state.watch, key_db), &{&1, key_db})
          end)
          |> Enum.uniq_by(&elem(&1, 0))
          |> Enum.each(fn {{ref, pid}, key_db} ->
            send(pid, {ref, %Vdr.WatchEvent.Update{command: command, db: key_db}})
          end)

        # Regular key-based commands
        _ ->
          keys =
            case command do
              {:copy, src, dest, _, target} -> [{target, dest}, {db, src}]
              {:move_key, key, target} -> [{target, key}, {db, key}]
              _ -> Enum.map(affected_keys, &{db, &1})
            end

          Enum.flat_map(keys, fn {key_db, key} ->
            exact = Vdr.TS.Watch.lookup(state.watch, key_db, key)
            prefix = Vdr.TS.Watch.lookup_prefix(state.watch, key_db, key)
            Enum.map(exact ++ prefix, &{&1, key_db})
          end)
          |> Enum.uniq_by(&elem(&1, 0))
          |> Enum.each(fn {{ref, pid}, key_db} ->
            send(pid, {ref, %Vdr.WatchEvent.Update{command: command, db: key_db}})
          end)
      end
    end

    :ok
  end
end
