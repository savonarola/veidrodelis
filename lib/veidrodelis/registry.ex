defmodule Vdr.Registry do
  @moduledoc """
  Registry for Veidrodelis instances.
  """

  defmodule State do
    defstruct instances: %{}, publishers: %{}, retiring: %{}
  end

  use GenServer

  require Logger

  @tab __MODULE__

  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  def register(pid, id, handle) do
    GenServer.call(__MODULE__, {:register, pid, id, handle})
  end

  def unregister(pid, id) do
    GenServer.call(__MODULE__, {:unregister, pid, id})
  end

  def lookup(id) do
    case :ets.lookup(@tab, id) do
      [{^id, handle}] -> {:ok, handle}
      [] -> :not_found
    end
  end

  @doc false
  def resolve(pid) when is_pid(pid), do: GenServer.call(__MODULE__, {:resolve, pid})
  def resolve(id), do: lookup(id)

  @spec read_source(term()) :: reference() | :not_connected | :diverged | :not_ready
  def read_source(id) do
    case lookup(id) do
      {:ok, handle} -> source(handle)
      :not_found -> :not_connected
    end
  end

  @spec read_handle(term()) :: {:ok, Veidrodelis.read_handle()} | {:error, :not_connected}
  def read_handle(id), do: GenServer.call(__MODULE__, {:read_handle, id})

  def init(_opts) do
    :ets.new(@tab, [:named_table, :set, :protected, read_concurrency: true])
    {:ok, %State{instances: %{}}}
  end

  def handle_call({:resolve, pid}, _from, state) do
    result =
      case state.instances[pid] do
        {id, _} -> lookup(id)
        nil -> :not_found
      end

    {:reply, result, state}
  end

  def handle_call({:read_handle, id}, _from, state) do
    case lookup(id) do
      {:ok, %Vdr.Handle{handle_state: %{ts_storage: _}}} ->
        reader = Vdr.TS.read_handle(Map.fetch!(state.publishers, id))
        {:reply, {:ok, {Vdr.ReadHandle, reader}}, state}

      _ ->
        {:reply, {:error, :not_connected}, state}
    end
  end

  def handle_call({:register, pid, id, handle}, _from, state) do
    case state.instances do
      %{^pid => {other_id, _}} when other_id != id ->
        {:reply,
         {:error,
          %{reason: :already_registered_with_different_id, id: id, other_id: other_id, pid: pid}},
         state}

      %{^pid => {^id, _}} ->
        :ets.insert(@tab, {id, handle})
        {:reply, :ok, publish(state, pid, id, handle)}

      _ ->
        state = remove_dead_owner(state, id)

        case :ets.insert_new(@tab, {id, handle}) do
          true ->
            ref = Process.monitor(pid)
            state = %{state | instances: Map.put(state.instances, pid, {id, ref})}
            {:reply, :ok, publish(state, pid, id, handle)}

          false ->
            {:reply, {:error, %{reason: :id_already_registered, id: id, pid: pid}}, state}
        end
    end
  end

  def handle_call({:unregister, pid, id}, _from, state) do
    case state.instances do
      %{^pid => {^id, ref}} ->
        Process.demonitor(ref, [:flush])
        {:reply, :ok, remove(state, pid, id)}

      _ ->
        {:reply, {:error, {:not_registered, pid}}, state}
    end
  end

  def handle_call(_unknown_message, _from, state) do
    {:reply, {:error, :unknown_call}, state}
  end

  def handle_info({:DOWN, ref, :process, pid, _reason}, state) do
    case state.instances do
      %{^pid => {id, ^ref}} ->
        {:noreply, remove(state, pid, id)}

      %{^pid => _} ->
        Logger.warning("Process #{inspect(pid)} is monitored with unknown ref #{inspect(ref)}")
        {:noreply, state}

      _ ->
        {:noreply, state}
    end
  end

  def handle_info({:retire, id}, state) do
    state = %{state | retiring: Map.delete(state.retiring, id)}
    if :ets.member(@tab, id), do: {:noreply, state}, else: {:noreply, retire(state, id)}
  end

  def handle_info(_unknown_message, state) do
    {:noreply, state}
  end

  defp source(%Vdr.Handle{handle_state: %{diverged: true}}), do: :diverged
  defp source(%Vdr.Handle{handle_state: %{ready: true, ts_storage: storage}}), do: storage
  defp source(%Vdr.Handle{handle_state: %{ready: false}}), do: :not_ready
  defp source(_), do: :not_connected

  defp publish(state, pid, id, %Vdr.Handle{handle_state: %{ts_storage: _}} = handle) do
    publishers = Map.put_new_lazy(state.publishers, id, &Vdr.TS.new_publisher/0)
    :ok = Vdr.TS.publish(Map.fetch!(publishers, id), pid, source(handle))
    %{state | publishers: publishers}
  end

  defp publish(state, _pid, id, _handle), do: retire(state, id)

  # A supervisor can restart a projection before the registry receives DOWN.
  defp remove_dead_owner(state, id) do
    with {:ok, %Vdr.Handle{pid: pid}} when is_pid(pid) and node(pid) == node() <- lookup(id),
         {^id, ref} <- state.instances[pid],
         false <- Process.alive?(pid) do
      Process.demonitor(ref, [:flush])
      remove(state, pid, id)
    else
      _ -> state
    end
  end

  defp remove(state, pid, id) do
    :ets.delete(@tab, id)
    retire(%{state | instances: Map.delete(state.instances, pid)}, id)
  end

  defp retire(state, id) do
    if (publisher = state.publishers[id]) && Vdr.TS.disconnect(publisher) do
      # Keep the disconnected slot only while callers still hold a reader.
      timers =
        Map.put_new_lazy(state.retiring, id, fn ->
          Process.send_after(self(), {:retire, id}, 60_000)
        end)

      %{state | retiring: timers}
    else
      %{state | publishers: Map.delete(state.publishers, id)}
    end
  end
end
