defmodule StagedWrites do
  @moduledoc """
  Run `mix run benchmark/staged_writes.exs` with a release NIF.
  Set PORT to include a local test Redis primary. The benchmark writes
  temporary keys there. MS, READERS, MODES, PIPELINE and INTERVAL control the workload.
  Readers use DB 0. Set WRITE_DB=1 for a separate database. Add publish to
  MODES to update a hash across many batches and move it to DB 0 once.
  With PORT and a nonzero WRITE_DB, add mixed to MODES to send equal
  numbers of increments to each database in the same Redis pipeline.
  """
  alias Veidrodelis, as: V

  def run do
    Logger.configure(level: :warning)
    interval = integer("INTERVAL", 1)
    ms = integer("MS", 1000)
    db = integer("WRITE_DB", 0)
    key = "bench:" <> Base.encode16(:crypto.strong_rand_bytes(8))

    data =
      for i <- 1..1000,
          j <- 1..100,
          do: Vdr.Tuple.pack({{"a", "b"}, {to_string(i), to_string(j)}})

    Code.ensure_loaded!(V)
    buffered = function_exported?(V, :write_async, 3)
    opts = if buffered, do: [commit_interval: interval], else: []
    {:ok, store} = V.standalone_storage(opts)
    for chunk <- Enum.chunk_every(data, 1000), do: {:ok, _} = V.sadd(store, 0, key, chunk)
    default = if buffered, do: "sync,async,tx,async_tx", else: "sync,tx"
    modes = String.split(System.get_env("MODES", default), ",", trim: true)

    {redis, modes} =
      if System.get_env("PORT") do
        {:ok, redis} = Redix.start_link(port: integer("PORT", 0))

        for chunk <- Enum.chunk_every(data, 1000),
            do: Redix.command!(redis, ["SADD", key | chunk])

        {:ok, _} = V.start_link([id: :bench, port: integer("PORT", 0)] ++ opts)
        wait(fn -> V.get_replication_state(:bench) == :streaming end)
        Redix.command!(redis, ["SELECT", db])
        {redis, modes ++ ["replica"]}
      else
        {nil, modes}
      end

    IO.puts(
      "mode,write_db,readers,reads_s,updates_s,read_p50_us,read_p95_us,read_p99_us,drain_us,avg_batch,peak_queue,move_us"
    )

    for n <- String.split(System.get_env("READERS", "0,8,32"), ","), mode <- modes do
      source = if mode in ["replica", "mixed"], do: :bench, else: store
      storage = V.read_source(source)
      if buffered, do: Vdr.TS.take_commit_stats(storage)
      counter = key <> ":n:" <> mode <> n
      write = writer(mode, store, db, counter, redis)

      tasks =
        for _ <- 1..String.to_integer(n)//1 do
          Task.async(fn ->
            receive do
              {:go, deadline} -> read(source, key, deadline, [])
            end
          end)
        end

      start = now()
      deadline = start + ms * 1000
      for task <- tasks, do: send(task.pid, {:go, deadline})
      {total, ticket} = produce(write, deadline, 0)
      sent = now()
      if ticket, do: :ok = V.await(ticket)

      move_us =
        cond do
          mode == "publish" ->
            {:ok, nil} = V.hget(store, 0, counter, "1")
            {elapsed, {:ok, true}} = :timer.tc(fn -> V.move(store, db, counter, 0, true) end)
            expected = to_string(div(total, 64))
            {:ok, ^expected} = V.hget(store, 0, counter, "1")
            {:ok, nil} = V.hget(store, db, counter, "1")
            elapsed

          mode == "mixed" ->
            expected = {:ok, to_string(div(total, 2))}

            wait(fn ->
              V.get(source, db, counter) == expected and V.get(source, 0, counter) == expected
            end)

            0

          true ->
            wait(fn -> V.get(source, db, counter) == {:ok, to_string(total)} end)
            0
        end

      finish = now()

      {commits, commands, peak} =
        if buffered, do: Vdr.TS.take_commit_stats(storage), else: {0, 0, 0}

      samples =
        tasks |> Task.await_many(:infinity) |> List.flatten() |> Enum.sort() |> List.to_tuple()

      count = tuple_size(samples)

      latency =
        for p <- [50, 95, 99],
            do: if(count > 0, do: elem(samples, div(count * p - 1, 100)), else: 0)

      IO.puts(
        Enum.join(
          [mode, db, n, round(count * 1000 / ms), round(total * 1_000_000 / (finish - start))] ++
            latency ++ [finish - sent, round(commands / max(commits, 1)), peak, move_us],
          ","
        )
      )

      if mode == "replica", do: Redix.command!(redis, ["DEL", counter])

      if mode == "mixed" do
        Redix.pipeline!(redis, [["DEL", counter], ["SELECT", 0], ["DEL", counter], ["SELECT", db]])
      end
    end

    if redis do
      Redix.command!(redis, ["SELECT", 0])
      Redix.command!(redis, ["DEL", key])
    end
  end

  defp writer(mode, store, db, key, redis) do
    cmd = {:incr, key}
    batch = List.duplicate(cmd, 64)
    size = integer("PIPELINE", 256)
    pipeline = List.duplicate(["INCR", key], size)

    case mode do
      "sync" ->
        fn ->
          {:ok, _} = V.incr(store, db, key)
          {1, nil}
        end

      "async" ->
        fn ->
          {:ok, t} = V.write_async(store, db, cmd)
          {1, t}
        end

      "tx" ->
        fn ->
          {:ok, _} = V.write_tx(store, db, batch)
          {64, nil}
        end

      "async_tx" ->
        fn ->
          {:ok, t} = V.write_tx_async(store, db, batch)
          {64, t}
        end

      "publish" when db != 0 ->
        fields = for i <- 1..64, do: {:hincrby, key, to_string(i), 1}

        fn ->
          {:ok, ticket} = V.write_tx_async(store, db, fields)
          {64, ticket}
        end

      "replica" ->
        fn ->
          Redix.pipeline!(redis, pipeline)
          {size, nil}
        end

      "mixed" when db != 0 and size >= 2 and rem(size, 2) == 0 and is_pid(redis) ->
        half = Enum.take(pipeline, div(size, 2))
        commands = half ++ [["SELECT", 0]] ++ half ++ [["SELECT", db]]

        fn ->
          Redix.pipeline!(redis, commands)
          {size, nil}
        end
    end
  end

  defp produce(write, deadline, total) do
    {count, ticket} = write.()

    if now() < deadline,
      do: produce(write, deadline, total + count),
      else: {total + count, ticket}
  end

  defp read(source, key, deadline, samples) do
    start = now()
    cursor = V.sscan(source, 0, key, encoding: :tuple, match: {{"a", "b"}, {"500", :"$1"}})
    {:ok, rows} = V.all(cursor)
    100 = length(rows)
    stop = now()
    samples = [stop - start | samples]
    if stop < deadline, do: read(source, key, deadline, samples), else: samples
  end

  defp wait(fun, left \\ 10000)
  defp wait(_, 0), do: raise("commit timeout")

  defp wait(fun, left) do
    unless fun.() do
      Process.sleep(1)
      wait(fun, left - 1)
    end
  end

  defp now, do: System.monotonic_time(:microsecond)
  defp integer(name, default), do: String.to_integer(System.get_env(name, to_string(default)))
end

StagedWrites.run()
