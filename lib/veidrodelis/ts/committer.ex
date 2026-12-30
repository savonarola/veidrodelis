defmodule Vdr.TS.Committer do
  @moduledoc false
  use GenServer

  def interval(opts) do
    value = Keyword.get(opts, :commit_interval, 1)

    unless is_integer(value) and value in 0..0xFFFFFFFF,
      do: raise(ArgumentError, "commit_interval must be an unsigned 32-bit integer")

    value
  end

  def start(store, interval) do
    {:ok, pid} = GenServer.start(__MODULE__, interval, hibernate_after: 100)
    true = Vdr.TS.set_committer(store, pid)
    :ok
  end

  def wait(pid, epoch) do
    GenServer.call(pid, {:await, epoch}, :infinity)
  catch
    :exit, _ -> {:error, :committer_down}
  end

  @impl true
  def init(interval), do: {:ok, %{interval: interval, timer: nil, epoch: 0, waiters: []}}

  @impl true
  def handle_call({:close, store}, _, state) do
    state = commit(store, state)
    :ok = Vdr.TS.destroy(store)
    {:stop, :normal, :ok, state}
  end

  def handle_call({:await, epoch}, from, state) do
    if epoch <= state.epoch do
      {:reply, :ok, state}
    else
      {:noreply, %{state | waiters: [{epoch, from} | state.waiters]}}
    end
  end

  @impl true
  def handle_info(:close_store, state), do: {:stop, :normal, state}

  def handle_info({tag, _, epoch}, state)
      when tag in [:dirty, :commit_now] and epoch <= state.epoch,
      do: {:noreply, state}

  def handle_info({:dirty, store, epoch}, state) do
    msg = {:commit_now, store, epoch}

    timer =
      if state.interval == 0 do
        send(self(), msg)
        nil
      else
        Process.send_after(self(), msg, state.interval)
      end

    {:noreply, %{state | timer: timer}}
  end

  def handle_info({:commit_now, store, _}, state), do: {:noreply, commit(store, state)}

  defp commit(store, state) do
    if state.timer, do: Process.cancel_timer(state.timer)
    epoch = Vdr.TS.commit(store)
    {done, pending} = Enum.split_with(state.waiters, fn {n, _} -> n <= epoch end)
    for {_, from} <- done, do: GenServer.reply(from, :ok)
    %{state | epoch: epoch, waiters: pending, timer: nil}
  end
end
