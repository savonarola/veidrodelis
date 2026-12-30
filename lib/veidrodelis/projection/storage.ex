defmodule Vdr.Projection.Storage do
  @moduledoc """
  Manage projection storage, publication, commits and watches.
  """

  defstruct [
    :ts_storage,
    :id,
    :backend,
    :new_ts_storage,
    :ready,
    :lua_opts,
    :watch,
    :monitors,
    :identity,
    :recovered,
    publishing: false,
    pending: [],
    buffered: false
  ]

  @type t :: %__MODULE__{
          backend: Veidrodelis.backend(),
          ts_storage: Vdr.TS.storage(),
          id: term(),
          new_ts_storage: reference() | nil,
          ready: boolean(),
          lua_opts: keyword(),
          buffered: boolean(),
          pending: list(),
          watch: Vdr.TS.Watch.t(),
          monitors: %{pid() => reference()}
        }
  @typep result :: {:ok, t()} | {:error, term()}
  @typep check :: (t(), [Vdr.Projection.op()], list() -> result())

  @doc "Register a projection before publishing its first store."
  @spec init(term(), Veidrodelis.backend(), keyword(), boolean()) :: {:ok, t()} | {:error, term()}
  def init(id, backend, lua_opts \\ [], buffered \\ false) do
    identity =
      case Keyword.get(lua_opts, :storage, :memory) do
        :memory -> nil
        {_, opts} -> Keyword.fetch!(opts, :identity)
      end

    state = %__MODULE__{
      id: id,
      backend: backend,
      identity: identity,
      lua_opts: lua_opts,
      buffered: buffered,
      ts_storage: Vdr.TS.create(lua_opts),
      ready: false,
      watch: Vdr.TS.Watch.create(),
      monitors: %{}
    }

    with :ok <- register(state, false), do: recover(state)
  end

  def options(:memory, _, _), do: :memory

  def options({tag, opts}, backend, source) do
    {version, opts} = Keyword.pop(opts, :version, 1)
    {source_id, opts} = Keyword.pop(opts, :source_id, nil)
    identity = :erlang.term_to_binary({1, backend, source, source_id, version})
    opts = if backend == :postgres, do: Keyword.put(opts, :sync, true), else: opts
    {tag, Keyword.put(opts, :identity, identity)}
  end

  defp recover(%{identity: nil} = state), do: {:ok, state}

  defp recover(%{identity: identity} = state) do
    case Vdr.TS.checkpoint(state.ts_storage) do
      :not_found ->
        {:ok, state}

      {:ok, {^identity, "", ""}} ->
        {:ok, state}

      {:ok, {^identity, cursor, user}} ->
        case :erlang.binary_to_term(cursor, [:safe]) do
          {ready, progress} when is_boolean(ready) and is_map(progress) ->
            {:ok, %{state | recovered: {ready, progress, user}}}

          _ ->
            {:error, :invalid_checkpoint}
        end

      _ ->
        {:error, :invalid_checkpoint}
    end
  rescue
    ArgumentError -> {:error, :invalid_checkpoint}
  end

  def restored(state, ready) do
    state = %{state | ready: ready, recovered: nil}
    :ok = register(state, false)
    state
  end

  def persist(state, progress, bytes) do
    ready = state.ready or state.publishing
    marker = {state.identity, :erlang.term_to_binary({ready, progress}), bytes}
    commands = state.pending |> Enum.reverse() |> Enum.concat()

    with :ok <- Vdr.TS.persist(state.ts_storage, commands, marker) do
      state = %{state | pending: [], publishing: false}

      if ready and not state.ready do
        publish(%{state | ready: true})
      else
        notify_batch(state, commands)
      end
    end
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

  @doc "Create an empty replacement store while retaining the current store for readers."
  @spec begin_rebuild(t()) :: {:ok, t()}
  def begin_rebuild(%{identity: identity} = state) when not is_nil(identity) do
    state = restored(%{state | pending: [], publishing: false}, false)

    with :ok <- Vdr.TS.reset(state.ts_storage, {identity, "", ""}),
         do: {:ok, state}
  end

  def begin_rebuild(%__MODULE__{} = state) do
    {:ok, %{state | new_ts_storage: Vdr.TS.create(state.lua_opts), pending: []}}
  end

  @doc "Return the readiness of the store receiving writes."
  @spec build_status(t()) :: Vdr.Projection.status()
  def build_status(%{publishing: true}), do: :ready
  def build_status(%{new_ts_storage: nil, ready: true}), do: :ready
  def build_status(_), do: :initializing

  @doc "Switch readers to the completed store and notify watchers once."
  @spec declare_ready(t()) :: {:ok, t()}
  def declare_ready(%{new_ts_storage: nil, ready: true} = state), do: {:ok, state}

  def declare_ready(%{identity: identity} = state) when not is_nil(identity),
    do: {:ok, %{state | publishing: true}}

  def declare_ready(%{new_ts_storage: store} = state) when not is_nil(store) do
    new_state = %{state | ts_storage: state.new_ts_storage, new_ts_storage: nil, ready: true}

    publish(new_state)
  end

  defp publish(new_state) do
    :ok = register(new_state, false)

    Enum.each(Vdr.TS.Watch.all_watchers(new_state.watch), fn {pid, ref} ->
      send(pid, {ref, %Vdr.WatchEvent.Init{}})
    end)

    {:ok, new_state}
  end

  @doc "Block reads from a failed projection until a replacement is ready."
  @spec invalidate(t()) :: t()
  def invalidate(state) do
    state = %{state | ready: false, pending: [], new_ts_storage: nil, publishing: false}
    :ok = register(state, true)
    state
  end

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

  def handle_info(%{ts_storage: {_, pid, _}}, {:EXIT, pid, reason}),
    do: exit({:storage_down, reason})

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

  @doc "Clear both the published store and any replacement being built."
  @spec destroy(t()) :: :ok
  def destroy(%__MODULE__{ts_storage: ts_storage, new_ts_storage: new_ts_storage}) do
    if ts_storage, do: Vdr.TS.destroy(ts_storage)
    if new_ts_storage, do: Vdr.TS.destroy(new_ts_storage)
    :ok
  end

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

  @doc """
  Apply snapshot writes immediately and stage buffered live writes.
  By default a failed batch sends no watch events. Pass a result handler
  to check commands individually. Use the same handler for `commit/2`.
  """
  @spec project(t(), [Vdr.Projection.op()], boolean(), check()) :: result()
  def project(state, commands, fail_closed \\ true, check \\ &check_batch/3)
  def project(state, [], _, _), do: {:ok, state}

  def project(%{identity: identity} = state, commands, _, _) when not is_nil(identity),
    do: {:ok, %{state | pending: [commands | state.pending]}}

  def project(%{new_ts_storage: nil, buffered: true} = state, commands, fail_closed, check) do
    case Vdr.TS.stage(state.ts_storage, 0, commands, fail_closed) do
      {:ok, ticket, full} ->
        state = %{state | pending: [{ticket, commands} | state.pending]}
        if full, do: commit(state, check), else: {:ok, state}

      {:full, nil, _} ->
        with {:ok, state} <- commit(state, check),
             do: project(state, commands, fail_closed, check)
    end
  end

  def project(state, commands, fail_closed, check) do
    results = Vdr.TS.tx(state.new_ts_storage || state.ts_storage, commands, fail_closed)
    check.(state, commands, results)
  end

  @doc "Commit staged writes and notify watchers after checking their results."
  @spec commit(t(), check()) :: result()
  def commit(state, check \\ &check_batch/3)
  def commit(%{pending: []} = state, _), do: {:ok, state}
  def commit(%{identity: identity} = state, _) when not is_nil(identity), do: {:ok, state}

  def commit(state, check) do
    Vdr.TS.commit(state.ts_storage)

    Enum.reduce_while(Enum.reverse(state.pending), {:ok, %{state | pending: []}}, fn
      {ticket, commands}, {:ok, state} ->
        result =
          case Vdr.TS.ticket_result(ticket) do
            :ok -> notify_batch(state, commands)
            results -> check.(state, commands, results)
          end

        case result do
          {:ok, _} = ok -> {:cont, ok}
          error -> {:halt, error}
        end
    end)
  end

  defp check_batch(state, commands, results) do
    if Enum.all?(results, &match?({:ok, _}, &1)) do
      notify_batch(state, commands)
    else
      {:error, :write_failed}
    end
  end

  defp notify_batch(state, commands) do
    if map_size(state.monitors) > 0 do
      Enum.each(commands, fn {db, cmd} -> notify(state, db, cmd) end)
    end

    {:ok, state}
  end

  @doc "Return the keys affected by a storage command."
  def affected_keys(command) do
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

  @doc "Notify watchers of a successful write to the published store."
  def notify(state, db, command) do
    if state.ready and is_nil(state.new_ts_storage) and map_size(state.monitors) > 0 do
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
              _ -> Enum.map(affected_keys(command), &{db, &1})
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
