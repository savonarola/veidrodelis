defmodule Vdr.TS.RocksDB.Stream do
  @moduledoc """
  Experimental Redis Streams projection. Use a dedicated store and a stable
  source ID. Change the ID when replacing the upstream stream generation.
  """
  use GenServer
  alias Vdr.TS.RocksDB, as: R
  alias Vdr.TS.RocksDB.Storage
  @start "0-0"

  @callback init() :: term()
  @callback dump(term()) :: binary()
  @callback load(binary()) :: {:ok, term()} | {:error, term()}
  @callback handle_record(
              %{stream: binary(), id: binary(), fields: [{binary(), binary()}]},
              :initializing | :ready,
              term()
            ) :: {:ok, [R.op()], term()} | {:error, term()}

  def start_link(opts), do: GenServer.start_link(__MODULE__, opts)
  def status(pid), do: GenServer.call(pid, :status)

  @doc "Get a reusable reader for direct calls outside the projection process."
  def reader(pid), do: GenServer.call(pid, :reader)
  def read_tx(pid, db, commands) when is_pid(pid), do: read_tx(reader(pid), db, commands)
  def read_tx(table, db, commands), do: Storage.read_tx(table, db, commands)

  @impl true
  def init(opts) do
    Process.flag(:trap_exit, true)
    {stream, client} = Keyword.fetch!(opts, :source)
    callback = Keyword.fetch!(opts, :callback)

    identity =
      :erlang.term_to_binary(
        {Keyword.fetch!(opts, :source_id), stream, Keyword.get(client, :database, 0), callback,
         Keyword.fetch!(opts, :version)}
      )

    with {:ok, store} <- Storage.open(Keyword.get(opts, :storage, :memory)) do
      state = %{
        store: store,
        table: :ets.new(:reader, [:protected, read_concurrency: true]),
        identity: identity,
        stream: stream,
        client: client,
        callback: callback,
        worker: nil,
        phase: :connecting,
        ready: false,
        id: @start,
        anchor: nil,
        user: nil
      }

      case restore(state) do
        {:ok, state} ->
          Storage.schedule_sync(store)
          if state.ready, do: Storage.publish(state.table, store)
          {:ok, state, {:continue, :connect}}

        {:error, reason} ->
          Storage.close(store)
          {:stop, reason}
      end
    else
      {:error, reason} -> {:stop, reason}
    end
  end

  defp restore(%{identity: identity} = state) do
    case Storage.checkpoint(state.store) do
      :not_found ->
        {:ok, %{state | user: state.callback.init()}}

      {:ok, {^identity, id, bytes}} ->
        with {ready, anchor, user} when is_boolean(ready) and is_binary(user) <-
               :erlang.binary_to_term(bytes, [:safe]),
             true <- valid_position?(id, anchor),
             {:ok, user} <- state.callback.load(user) do
          {:ok, %{state | ready: ready, id: id, anchor: anchor, user: user}}
        else
          _ -> {:error, :invalid_checkpoint}
        end

      {:ok, _} ->
        {:error, :incompatible_source}

      {:error, _} = error ->
        error
    end
  rescue
    _ -> {:error, :invalid_checkpoint}
  end

  defp valid_position?(@start, nil), do: true

  defp valid_position?(id, [id, fields]) when is_list(fields) and fields != [] do
    Regex.match?(~r/^\d+-\d+\z/, id) and rem(length(fields), 2) == 0 and
      Enum.all?(fields, &is_binary/1)
  end

  defp valid_position?(_, _), do: false

  defp checkpoint(state) do
    bytes = state.callback.dump(state.user)
    true = is_binary(bytes)
    {state.identity, state.id, :erlang.term_to_binary({state.ready, state.anchor, bytes})}
  end

  @impl true
  def handle_continue(:connect, state) do
    owner = self()
    %{stream: stream, client: opts, id: id, anchor: anchor} = state

    worker =
      spawn_link(fn ->
        case Redix.start_link([sync_connect: true, exit_on_disconnection: true] ++ opts) do
          {:ok, client} -> catch_up(owner, client, stream, id, anchor)
          {:error, _} -> exit(:connection_failed)
        end
      end)

    {:noreply, %{state | worker: worker, phase: :connecting}}
  end

  @impl true
  def handle_call(:status, _, state), do: {:reply, Map.take(state, [:id, :ready, :phase]), state}
  def handle_call(:reader, _, state), do: {:reply, state.table, state}

  def handle_call(:gap, {worker, _}, %{worker: worker} = state) do
    Storage.invalidate(state.table)

    next = %{
      state
      | ready: false,
        phase: :rebuilding,
        user: state.callback.init(),
        id: @start,
        anchor: nil
    }

    {:ok, store} = Storage.reset(state.store, fn -> checkpoint(next) end)
    {:reply, :ok, %{next | store: store}}
  end

  def handle_call({:batch, entries, phase}, {worker, _}, %{worker: worker} = state) do
    status = if state.ready, do: :ready, else: :initializing

    {ops, next} =
      Enum.map_reduce(entries, state, fn [id, fields] = entry, acc ->
        pairs = for [k, v] <- Enum.chunk_every(fields, 2), do: {k, v}
        record = %{stream: state.stream, id: id, fields: pairs}
        {:ok, commands, user} = state.callback.handle_record(record, status, acc.user)
        {commands, %{acc | user: user, anchor: entry, id: id}}
      end)

    next = %{next | phase: phase, ready: state.ready or phase == :streaming}

    if entries != [] or not state.ready do
      :ok = Storage.commit(state.store, Enum.concat(ops), fn -> checkpoint(next) end)
    end

    if next.ready and not state.ready, do: Storage.publish(state.table, next.store)
    {:reply, :ok, next}
  end

  @impl true
  def handle_info({:EXIT, worker, _}, %{worker: worker} = state) do
    Process.send_after(self(), :retry, 200)
    {:noreply, %{state | worker: nil, phase: :disconnected}}
  end

  def handle_info(:retry, %{worker: nil} = state), do: {:noreply, state, {:continue, :connect}}

  def handle_info(:sync_wal, state) do
    case Storage.sync(state.store) do
      :ok ->
        Storage.schedule_sync(state.store)
        {:noreply, state}

      {:error, _} ->
        {:stop, :wal_sync_failed, state}
    end
  end

  @impl true
  def format_status(status) do
    status
    |> Map.update!(:state, &Map.take(&1, [:id, :ready, :phase]))
    |> Map.replace(:message, :redacted)
    |> Map.replace(:log, [])
  end

  @impl true
  def terminate(_, state) do
    if state.worker, do: Process.exit(state.worker, :shutdown)
    Storage.invalidate(state.table)

    try do
      :ok = Storage.sync(state.store)
    after
      Storage.close(state.store)
    end
  end

  defp catch_up(owner, client, stream, id, anchor) do
    if valid?(client, stream, anchor) do
      case Redix.command!(client, ["XREVRANGE", stream, "+", "-", "COUNT", 1]) do
        [] -> live(owner, client, stream, id, anchor)
        [[target, _]] -> replay(owner, client, stream, id, anchor, target)
      end
    else
      rebuild(owner, client, stream)
    end
  end

  defp rebuild(owner, client, stream) do
    :ok = GenServer.call(owner, :gap, :infinity)
    catch_up(owner, client, stream, @start, nil)
  end

  defp replay(owner, client, stream, id, anchor, id), do: live(owner, client, stream, id, anchor)

  defp replay(owner, client, stream, id, anchor, target) do
    entries = Redix.command!(client, ["XRANGE", stream, "(" <> id, target, "COUNT", 256])

    if entries == [] or not valid?(client, stream, anchor) do
      rebuild(owner, client, stream)
    else
      :ok = GenServer.call(owner, {:batch, entries, :replaying}, :infinity)
      [last, _] = entry = List.last(entries)
      replay(owner, client, stream, last, entry, target)
    end
  end

  defp live(owner, client, stream, id, anchor) do
    if valid?(client, stream, anchor) do
      :ok = GenServer.call(owner, {:batch, [], :streaming}, :infinity)
      follow(owner, client, stream, id, anchor)
    else
      rebuild(owner, client, stream)
    end
  end

  defp follow(owner, client, stream, id, anchor) do
    reply = Redix.command!(client, ["XREAD", "BLOCK", 500, "COUNT", 256, "STREAMS", stream, id])

    cond do
      not valid?(client, stream, anchor) ->
        rebuild(owner, client, stream)

      is_nil(reply) ->
        follow(owner, client, stream, id, anchor)

      true ->
        [[^stream, entries]] = reply
        :ok = GenServer.call(owner, {:batch, entries, :streaming}, :infinity)
        [last, _] = entry = List.last(entries)
        follow(owner, client, stream, last, entry)
    end
  end

  defp valid?(_, _, nil), do: true

  defp valid?(client, stream, [id, _] = anchor),
    do: Redix.command!(client, ["XRANGE", stream, id, id]) == [anchor]
end
