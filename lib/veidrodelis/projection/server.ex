defmodule Vdr.Projection.Server do
  @moduledoc false
  use GenServer
  require Logger
  alias Vdr.TSProj

  @sources %{kafka: Veidrodelis.Kafka, mqtt: Veidrodelis.MQTT, postgres: Veidrodelis.Postgres}

  def start_link(name, opts, common) do
    source = Map.fetch!(@sources, name)
    callback = Keyword.fetch!(opts, :callback_module)

    required =
      [init: 1, handle_record: 3] ++ if(name == :kafka, do: [handle_tombstone: 3], else: [])

    for {fun, arity} <- required do
      unless Code.ensure_loaded?(callback) and function_exported?(callback, fun, arity),
        do: raise(ArgumentError, "missing #{inspect(callback)}.#{fun}/#{arity}")
    end

    config = source.validate!(Keyword.drop(opts, [:callback_module, :callback_opts]))
    interval = Vdr.TS.Committer.interval(common)
    lua = Keyword.take(common, [:lua_instruction_limit, :lua_memory_limit])
    Vdr.TS.lua_limits(lua)
    delay = Keyword.get(common, :reconnect_delay_ms, 1000)
    max_delay = Keyword.get(common, :max_reconnect_delay_ms, 30_000)

    unless is_integer(delay) and delay > 0 and is_integer(max_delay) and max_delay >= delay,
      do: raise(ArgumentError, "invalid reconnect delays")

    args = %{
      name: name,
      source: source,
      opts: config,
      callback: callback,
      args: Keyword.get(opts, :callback_opts, []),
      id: common[:id],
      lua: lua,
      interval: interval,
      delay: delay,
      initial: delay,
      max_delay: max_delay,
      reconnect: Keyword.get(common, :reconnect, true),
      worker: nil,
      progress: %{},
      projection: nil,
      user: nil,
      fresh: true,
      phase: :connecting,
      last_error: nil
    }

    GenServer.start_link(__MODULE__, args)
  end

  @impl true
  def init(state) do
    Process.flag(:trap_exit, true)
    Logger.metadata(vdr: state.id)

    with {:ok, projection} <- TSProj.init(id: state.id, backend: state.name, lua_opts: state.lua),
         {:ok, state} <-
           reset(%{state | projection: %{projection | buffered: state.interval > 0}}) do
      {:ok, state, {:continue, :connect}}
    else
      {:error, reason} -> {:stop, reason}
    end
  end

  defp reset(state) do
    {:ok, projection} = TSProj.handle_replication_start(state.projection)

    case state.callback.init(state.args) do
      {tag, user} when tag in [:ok, :ready] ->
        {:ok, projection} = publish(projection, tag)
        {:ok, %{state | projection: projection, user: user, fresh: false, progress: %{}}}

      {:error, _} = error ->
        error

      _ ->
        {:error, :invalid_init_result}
    end
  end

  @impl true
  def handle_continue(:connect, %{name: :postgres} = state) do
    {:ok, worker} = Veidrodelis.Postgres.connect(self(), state.opts)
    {:noreply, %{state | worker: worker, phase: :connecting}}
  end

  def handle_continue(:connect, state) do
    owner = self()
    %{source: source, opts: opts, progress: progress, interval: interval} = state

    worker =
      spawn_link(fn ->
        try do
          source.run(owner, opts, progress, interval)
        catch
          :exit, reason when is_atom(reason) ->
            exit(reason)

          :error, exception ->
            Logger.warning(
              "#{inspect(source)} failed: #{inspect(Exception.normalize(:error, exception).__struct__)}"
            )

            exit(:source_error)

          _, _ ->
            exit(:shutdown)
        end

        exit(:shutdown)
      end)

    {:noreply, %{state | worker: worker, phase: :connecting}}
  end

  # One synchronous request per bounded fetch or transaction limits in-flight data.
  def deliver(owner, events, progress, mode \\ :batch) do
    :ok = GenServer.call(owner, {:deliver, events, progress, mode}, :infinity)
  end

  def rebuild(owner), do: GenServer.call(owner, :rebuild, :infinity)

  @impl true
  def handle_call(:rebuild, {worker, _}, %{worker: worker} = state) do
    case reset(state) do
      {:ok, state} -> {:reply, :ok, state}
      {:error, reason} -> {:stop, reason, state}
    end
  end

  def handle_call({:deliver, events, progress, mode}, {worker, _}, %{worker: worker} = state) do
    case apply_events(state, events, mode) do
      {:ok, next} ->
        phase = Map.get(progress, :phase, state.phase)

        {:reply, :ok,
         %{
           next
           | progress: progress,
             phase: phase,
             last_error: nil,
             delay: if(phase == :streaming, do: state.initial, else: state.delay)
         }}

      {:error, reason} ->
        Logger.error("Projection failed for #{state.name}: #{inspect(reason)}")
        projection = TSProj.invalidate(state.projection)
        Process.exit(worker, :shutdown)
        {:noreply, %{state | projection: projection, user: nil, fresh: true, last_error: reason}}
    end
  end

  def handle_call(:diagnostics, _, state) do
    {:reply, Map.merge(state.progress, %{phase: state.phase, error: state.last_error}), state}
  end

  def handle_call({:callback_call, msg}, _, state) do
    {:reply, result, projection} = TSProj.handle_call(state.projection, msg)
    {:reply, result, %{state | projection: projection}}
  end

  def handle_call(_, _, state), do: {:reply, {:error, :stale_source}, state}

  defp apply_events(state, events, mode) do
    {state, pending, tag, _} =
      Enum.reduce(events, {state, [], :ok, 0}, fn event, {s, pending, tag, count} ->
        status = if s.projection.new_ts_storage, do: :initializing, else: :ready

        case translate(s.callback, event, status, s.user) do
          {action, ops, user} when action in [:ok, :ready] and is_list(ops) ->
            unless Enum.all?(ops, &valid_op?/1), do: throw(:invalid_operation)
            s = %{s | user: user}

            if mode == :transaction do
              count = count + length(ops)
              if count > s.opts[:transaction_limit], do: throw(:transaction_limit)
              {s, [ops | pending], if(tag == :ready, do: tag, else: action), count}
            else
              {write(s, ops, action), [], :ok, 0}
            end

          {:error, _} ->
            throw(:callback_error)

          _ ->
            throw(:invalid_callback_result)
        end
      end)

    state =
      if mode == :transaction,
        do: write(state, pending |> Enum.reverse() |> Enum.concat(), tag),
        else: state

    {:ok, %{state | projection: flush(state.projection)}}
  catch
    :throw, reason when is_atom(reason) -> {:error, reason}
    _, _ -> {:error, :projection_exception}
  end

  defp valid_op?({db, cmd})
       when is_integer(db) and db >= 0 and is_tuple(cmd) and tuple_size(cmd) > 0,
       do: is_atom(elem(cmd, 0))

  defp valid_op?(_), do: false

  defp translate(mod, event, status, user)
       when event in [:handle_snapshot_end, :handle_replay_end] do
    if function_exported?(mod, event, 2),
      do: apply(mod, event, [status, user]),
      else: {:ready, [], user}
  end

  defp translate(mod, %Vdr.Kafka.Record{value: nil} = record, status, user),
    do: mod.handle_tombstone(record, status, user)

  defp translate(mod, record, status, user), do: mod.handle_record(record, status, user)

  defp write(state, ops, action) do
    case TSProj.project(state.projection, ops) do
      {:ok, projection} ->
        {:ok, projection} = publish(projection, action)
        %{state | projection: projection}

      _ ->
        throw(:write_failed)
    end
  end

  defp publish(%{new_ts_storage: store} = projection, :ready) when not is_nil(store),
    do: TSProj.handle_streaming_start(flush(projection))

  defp publish(projection, _), do: {:ok, projection}

  defp flush(projection) do
    case TSProj.commit(projection) do
      {:ok, projection} -> projection
      _ -> throw(:write_failed)
    end
  end

  @impl true
  def handle_info({:EXIT, worker, reason}, %{worker: worker} = state) do
    error = state.last_error || if(is_atom(reason), do: reason, else: :connection_failed)

    state = %{
      state
      | worker: nil,
        phase: :disconnected,
        last_error: error,
        fresh: state.fresh or reason in [:partition_change, :replay_expired, :offset_out_of_range]
    }

    cond do
      state.fresh and state.name == :mqtt ->
        {:noreply, state}

      not state.reconnect ->
        {:noreply, state}

      true ->
        Process.send_after(self(), :retry, state.delay)
        {:noreply, %{state | delay: min(state.max_delay, state.delay * 2)}}
    end
  end

  def handle_info(:retry, state) do
    if state.fresh or state.name == :postgres do
      case reset(state) do
        {:ok, state} -> {:noreply, state, {:continue, :connect}}
        {:error, reason} -> {:stop, reason, state}
      end
    else
      {:noreply, state, {:continue, :connect}}
    end
  end

  def handle_info(msg, state) do
    {:noreply, projection} = TSProj.handle_info(state.projection, msg)
    {:noreply, %{state | projection: projection}}
  end

  @impl true
  def terminate(_, state) do
    if state.worker, do: Process.exit(state.worker, :shutdown)
    TSProj.handle_destroy(state.projection)
  end
end
