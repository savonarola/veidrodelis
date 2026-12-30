defmodule Vdr.Projection.Server do
  @moduledoc false
  use GenServer
  require Logger
  alias Vdr.Projection.Storage

  @doc "Start a projection and its linked backend worker."
  def start_link(name, backend, opts, common) do
    callback = Keyword.fetch!(opts, :callback_module)
    exports = callback.module_info(:exports)

    for {fun, arity} <- backend.required_callbacks() do
      unless {fun, arity} in exports,
        do: raise(ArgumentError, "missing #{inspect(callback)}.#{fun}/#{arity}")
    end

    config = backend.validate!(Keyword.drop(opts, [:callback_module, :callback_opts]))
    interval = Vdr.TS.Committer.interval(common)
    lua = Keyword.take(common, [:lua_instruction_limit, :lua_memory_limit])
    storage = Keyword.get_lazy(common, :storage, &Vdr.TS.default_storage/0)

    if storage != :memory do
      if name == :mqtt, do: raise(ArgumentError, "MQTT does not support persistent recovery")

      if name == :postgres and config[:slot_type] != :persistent,
        do: raise(ArgumentError, "RocksDB requires slot_type: :persistent")

      unless {:dump, 1} in exports and {:load, 1} in exports,
        do: raise(ArgumentError, "persistent callbacks must implement dump/1 and load/1")
    end

    source =
      {common[:id], callback, Keyword.take(config, [:topic, :publication, :slot, :database])}

    lua = Keyword.put(lua, :storage, Storage.options(storage, name, source))
    Vdr.TS.lua_limits(lua)
    delay = Keyword.get(common, :reconnect_delay_ms, 1000)
    max_delay = Keyword.get(common, :max_reconnect_delay_ms, 30_000)

    unless is_integer(delay) and delay > 0 and is_integer(max_delay) and max_delay >= delay,
      do: raise(ArgumentError, "invalid reconnect delays")

    args = %{
      name: name,
      backend: backend,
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
      resource: nil,
      progress: %{},
      projection: nil,
      user: nil,
      validity: :valid,
      phase: :connecting,
      last_error: nil
    }

    GenServer.start_link(__MODULE__, args)
  end

  @impl true
  def init(state) do
    Process.flag(:trap_exit, true)
    Logger.metadata(vdr: state.id)

    with {:ok, projection} <- Storage.init(state.id, state.name, state.lua, state.interval > 0),
         {:ok, state} <- restore(%{state | projection: projection}) do
      {:ok, state, {:continue, :connect}}
    else
      {:error, reason} -> {:stop, reason}
    end
  end

  defp restore(%{projection: %{recovered: nil}} = state), do: reset(state)

  defp restore(state) do
    {ready, progress, bytes} = state.projection.recovered

    with {:ok, user} <- state.callback.load(bytes) do
      projection = Storage.restored(state.projection, ready)
      {:ok, %{state | projection: projection, progress: progress, user: user}}
    end
  end

  defp reset(state) do
    {:ok, projection} = Storage.begin_rebuild(state.projection)

    case state.callback.init(state.args) do
      {action, user} when action in [:ok, :ready] ->
        {:ok, projection} = declare_ready(projection, action)
        {:ok, %{state | projection: projection, user: user, validity: :valid, progress: %{}}}

      {:error, _} = error ->
        error

      _ ->
        {:error, :invalid_init_result}
    end
  end

  @impl true
  def handle_continue(:connect, state) do
    case state.backend.start_link(self(), state.opts, state.progress, state.interval) do
      {:ok, worker} -> {:noreply, %{state | worker: worker, phase: :connecting}}
      {:error, reason} -> disconnected(state, reason)
    end
  end

  @doc "Wait for local commit before advancing source progress. Failure stops the worker."
  def deliver!(projection_pid, events, progress, mode \\ :batch) do
    :ok = GenServer.call(projection_pid, {:deliver, events, progress, mode}, :infinity)
  end

  @doc "Start a fresh store and reset callback state when the source cannot resume."
  def rebuild(projection_pid, reads \\ :keep) when reads in [:keep, :invalidate],
    do: GenServer.call(projection_pid, {:rebuild, reads}, :infinity)

  @doc "Remember a backend resource across worker exits and projection resets."
  def claim(projection_pid, resource), do: GenServer.call(projection_pid, {:claim, resource})

  @impl true
  def handle_call({:claim, resource}, {worker, _}, %{worker: worker} = state) do
    {:reply, :ok, %{state | resource: resource}}
  end

  def handle_call({:rebuild, reads}, {worker, _}, %{worker: worker} = state) do
    state =
      if reads == :invalidate and state.projection.ready,
        do: %{state | projection: Storage.invalidate(state.projection)},
        else: state

    case reset(state) do
      {:ok, state} -> {:reply, :ok, state}
      {:error, reason} -> {:stop, reason, state}
    end
  end

  def handle_call({:deliver, events, progress, mode}, {worker, _}, %{worker: worker} = state) do
    case apply_events(state, events, mode, progress) do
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
        projection = Storage.invalidate(state.projection)
        Process.exit(worker, :shutdown)

        {:noreply,
         %{state | projection: projection, user: nil, validity: :diverged, last_error: reason}}
    end
  end

  def handle_call(:diagnostics, _, state) do
    {:reply, Map.merge(state.progress, %{phase: state.phase, error: state.last_error}), state}
  end

  def handle_call({:callback_call, msg}, _, state) do
    {:reply, result, projection} = Storage.handle_call(state.projection, msg)
    {:reply, result, %{state | projection: projection}}
  end

  def handle_call(_, _, state), do: {:reply, {:error, :stale_source}, state}

  defp apply_events(state, events, mode, progress) do
    state = process_events(mode, events, state)

    if state.projection.identity do
      bytes = state.callback.dump(state.user)

      with :ok <- if(is_binary(bytes), do: :ok, else: {:error, :invalid_callback_state}),
           {:ok, projection} <- Storage.persist(state.projection, progress, bytes) do
        {:ok, %{state | projection: projection}}
      end
    else
      {:ok, %{state | projection: flush(state.projection)}}
    end
  catch
    :throw, reason when is_atom(reason) -> {:error, reason}
    _, _ -> {:error, :projection_exception}
  end

  defp process_events(:batch, events, state) do
    Enum.reduce(events, state, fn event, state ->
      {action, ops, state} = dispatch(state, event)
      write(state, ops, action)
    end)
  end

  defp process_events(:transaction, events, state) do
    {state, pending, ready_acc, _} =
      Enum.reduce(events, {state, [], :ok, 0}, &append_event/2)

    write(state, pending |> Enum.reverse() |> Enum.concat(), ready_acc)
  end

  defp append_event(event, {state, pending, ready_acc, count}) do
    {action, ops, state} = dispatch(state, event)
    count = count + length(ops)
    if count > state.opts[:transaction_limit], do: throw(:transaction_limit)
    {state, [ops | pending], accumulate_ready(ready_acc, action), count}
  end

  defp accumulate_ready(:ready, _), do: :ready
  defp accumulate_ready(:ok, action), do: action

  defp dispatch(state, event) do
    status = Storage.build_status(state.projection)

    case state.backend.dispatch(state.callback, event, status, state.user) do
      {action, ops, user} when action in [:ok, :ready] and is_list(ops) ->
        {action, ops, %{state | user: user}}

      {:error, _} ->
        throw(:callback_error)

      _ ->
        throw(:invalid_callback_result)
    end
  end

  defp write(state, ops, action) do
    case Storage.project(state.projection, ops) do
      {:ok, projection} ->
        {:ok, projection} = declare_ready(projection, action)
        %{state | projection: projection}

      _ ->
        throw(:write_failed)
    end
  end

  defp declare_ready(projection, :ready), do: Storage.declare_ready(flush(projection))

  defp declare_ready(projection, :ok), do: {:ok, projection}

  defp flush(projection) do
    case Storage.commit(projection) do
      {:ok, projection} -> projection
      _ -> throw(:write_failed)
    end
  end

  @impl true
  def handle_info({:EXIT, worker, reason}, %{worker: worker} = state) do
    disconnected(state, reason)
  end

  def handle_info({:retry, :resume}, %{worker: nil} = state),
    do: {:noreply, state, {:continue, :connect}}

  def handle_info({:retry, :rebuild}, %{worker: nil} = state) do
    case reset(state) do
      {:ok, state} -> {:noreply, state, {:continue, :connect}}
      {:error, reason} -> {:stop, reason, state}
    end
  end

  def handle_info(msg, state) do
    {:noreply, projection} = Storage.handle_info(state.projection, msg)
    {:noreply, %{state | projection: projection}}
  end

  defp disconnected(state, reason) do
    error = state.last_error || if(is_atom(reason), do: reason, else: :connection_failed)
    state = %{state | worker: nil, phase: :disconnected, last_error: error}
    recovery = state.backend.recovery(reason, state.validity)

    if state.reconnect and recovery != :stop do
      Process.send_after(self(), {:retry, recovery}, state.delay)
      {:noreply, %{state | delay: min(state.max_delay, state.delay * 2)}}
    else
      {:noreply, state}
    end
  end

  @impl true
  def terminate(_, state) do
    if state.worker, do: Process.exit(state.worker, :shutdown)
    if state.resource && is_nil(state.projection.identity), do: cleanup(state)
    Storage.destroy(state.projection)
  end

  defp cleanup(%{worker: worker} = state) do
    if worker do
      receive do
        {:EXIT, ^worker, _} -> :ok
      after
        250 -> throw(:worker_timeout)
      end
    end

    case state.backend.cleanup(state.opts, state.resource, state.progress) do
      :ok -> :ok
      {:error, reason} -> Logger.warning("#{state.name} cleanup failed: #{reason}")
    end
  catch
    :throw, :worker_timeout ->
      Logger.warning("#{state.name} cleanup skipped: worker still running")

    _, _ ->
      Logger.warning("#{state.name} cleanup failed")
  end
end
