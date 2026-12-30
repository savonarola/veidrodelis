defmodule Vdr.TS.RocksDB.Engine do
  @moduledoc """
  One ordered writer per RocksDB directory. Native reads use snapshots.
  """
  use GenServer
  alias Vdr.TS.RocksDB, as: R
  alias Vdr.TS
  @marker :erlang.term_to_binary({2, "standalone", "", ""})
  @queue_limit 4096

  def create(config, opts) do
    args = {config, opts, self()}

    {start, request} =
      if Keyword.has_key?(config, :identity) do
        {GenServer.start_link(__MODULE__, args), :db}
      else
        {GenServer.start(__MODULE__, args, hibernate_after: 100), :standalone}
      end

    case start do
      {:ok, pid} -> {:ok, {:rocksdb, pid, GenServer.call(pid, request)}}
      {:error, _} = error -> error
    end
  end

  def destroy({_, pid, _}) do
    if Process.alive?(pid), do: GenServer.stop(pid)
    :ok
  end

  def checkpoint({_, pid, _}), do: GenServer.call(pid, :checkpoint, :infinity)
  def reset({_, pid, _}, marker), do: GenServer.call(pid, {:reset, marker}, :infinity)

  def persist({_, pid, _}, ops, marker),
    do: GenServer.call(pid, {:project, ops, marker}, :infinity)

  def tx({_, pid, db}, ops, fail_closed),
    do: GenServer.call(pid, {:tx, db, ops, fail_closed}, :infinity)

  def lua_load({_, _, db}, script), do: TS.rocks_lua_compile(db, script)
  def write(store, db, input), do: send_write(store, :write, db, input)
  def submit(store, db, input), do: send_write(store, :submit, db, input)
  def completed(ticket), do: TS.rocks_result(ticket) != :pending
  def ticket_result(ticket), do: TS.rocks_result(ticket)

  defp send_write({_, pid, db}, kind, n, input) when not is_list(input) or length(input) >= 0 do
    GenServer.call(pid, {kind, db, n, input}, :infinity)
  catch
    :exit, _ -> {:error, :committer_down}
  end

  defp send_write(_, _, _, _), do: {:error, :invalid_command}

  def match_page({_, _, db}, n, query, cursor, {limit, batch}) do
    size = min(batch || 512, 512)

    with {:ok, scope} <- TS.scan_scope(query, cursor),
         {:ok, rows} <- TS.rocks_scan_rows(db, n, scope, size + 1) do
      TS.match_rows(rows, query, cursor, {limit, size})
    end
  end

  def direct(store, n, cmd) do
    with {:ok, [result]} <- read_tx(store, n, [cmd]), do: result
  end

  def read_tx({_, _, db}, n, commands) when is_list(commands),
    do: R.read_tx(db, n, commands)

  def read_tx({_, _, db}, n, script),
    do: TS.rocks_lua_run(db, n, script)

  @impl true
  def init({config, opts, owner}) do
    projection = Keyword.has_key?(config, :identity)
    if projection, do: Process.flag(:trap_exit, true)
    {identity, config} = Keyword.pop(config, :identity, "standalone")
    {sync, config} = Keyword.pop(config, :sync, false)
    {path, config} = Keyword.pop!(config, :path)
    unless is_boolean(sync), do: raise(ArgumentError, "sync must be boolean")

    with {:ok, db} <- open(path, config, if(projection, do: 20, else: 0)) do
      checkpoint = R.checkpoint(db)

      if checkpoint == :not_found or match?({:ok, {^identity, _, _}}, checkpoint) do
        {instructions, memory} = TS.lua_limits(opts)
        :ok = TS.rocks_lua_new(db, instructions, memory)

        {:ok,
         %{
           owner: Process.monitor(owner),
           db: db,
           sync: sync,
           interval: TS.Committer.interval(opts),
           queue: [],
           count: 0,
           timer: nil,
           epoch: 0
         }}
      else
        R.close(db)
        {:stop, :incompatible_checkpoint}
      end
    else
      {:error, reason} -> {:stop, reason}
    end
  end

  # A supervisor can restart a projection before the old writer finishes closing.
  defp open(path, config, attempts) do
    case R.open(path, config) do
      {:error, :locked} when attempts > 0 ->
        Process.sleep(25)
        open(path, config, attempts - 1)

      result ->
        result
    end
  end

  @impl true
  def handle_call(:standalone, _, s) do
    handle = TS.rocks_handle(s.db)
    Process.demonitor(s.owner, [:flush])
    {:reply, handle, %{s | owner: nil}, :hibernate}
  end

  def handle_call(:db, _, s), do: {:reply, s.db, s}
  def handle_call(:checkpoint, _, s), do: {:reply, R.checkpoint(s.db), s}

  def handle_call({:reset, {identity, cursor, bytes}}, _, s) do
    marker = :erlang.term_to_binary({2, identity, cursor, bytes})
    {:reply, TS.rocks_reset(s.db, marker), s}
  end

  def handle_call({:submit, _handle, n, input}, _, s) do
    count = if is_list(input), do: max(length(input), 1), else: 1
    s = if s.count + count > @queue_limit, do: drain(s), else: s
    timer = s.timer || :erlang.start_timer(s.interval, self(), :flush)
    ticket = TS.rocks_ticket()

    s = %{
      s
      | queue: [{n, input, ticket} | s.queue],
        epoch: s.epoch + 1,
        count: s.count + count,
        timer: timer
    }

    {:reply, {:ok, {self(), s.epoch, {__MODULE__, ticket}}},
     if(s.count >= @queue_limit, do: drain(s), else: s)}
  end

  def handle_call({:await, _}, _, s), do: {:reply, :ok, drain(s)}

  def handle_call({:write, _handle, n, input}, _, s) do
    s = drain(s)
    {:reply, write_now(s, n, input), s}
  end

  def handle_call({:tx, _handle, ops, fail_closed}, _, s) do
    s = drain(s)
    {:reply, transaction(s, ops, fail_closed), s}
  end

  def handle_call({:project, ops, marker}, _, s) do
    {:reply, R.commit(s.db, ops, marker, sync: s.sync), s}
  rescue
    ArgumentError -> {:reply, {:error, :invalid_command}, s}
  end

  @impl true
  def handle_info(:close_store, %{owner: nil} = s), do: {:stop, :normal, s}
  def handle_info({:timeout, timer, :flush}, %{timer: timer} = s), do: {:noreply, drain(s)}
  def handle_info({:timeout, _, :flush}, s), do: {:noreply, s}
  def handle_info({:DOWN, ref, :process, _, _}, %{owner: ref} = s), do: {:stop, :normal, s}

  defp drain(%{queue: []} = s), do: s

  defp drain(s) do
    Process.cancel_timer(s.timer)
    queue = Enum.reverse(s.queue)

    results = batch(s, queue)

    results = if is_list(results), do: results, else: List.duplicate(results, length(queue))

    for {{_, _, ticket}, result} <- Enum.zip(queue, results),
        do: TS.rocks_complete(ticket, result)

    %{s | queue: [], count: 0, timer: nil}
  end

  defp transaction(s, ops, fail_closed) do
    case TS.rocks_batch(
           s.db,
           ops,
           @marker,
           s.sync,
           if(fail_closed, do: :atomic, else: :replication)
         ) do
      {:error, _} = error -> List.duplicate(error, length(ops))
      results -> results
    end
  end

  defp write_now(s, n, input) do
    case batch(s, [{n, input, nil}]) do
      [result] -> result
      error -> error
    end
  end

  defp batch(s, queue) do
    inputs = for {n, input, _} <- queue, do: {n, input}
    TS.rocks_batch(s.db, inputs, @marker, s.sync, :standalone)
  rescue
    ArgumentError -> {:error, :invalid_command}
  end

  @impl true
  def terminate(_, s) do
    drain(s)
    R.close(s.db)
  end
end
