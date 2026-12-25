defmodule StagedWrites do
  @moduledoc """
  Run `mix run benchmark/staged_writes.exs` with a release NIF.
  Set PORT to include a local test Redis primary. The benchmark writes
  temporary keys there. MS, READERS, MODES, PIPELINE and INTERVAL control the workload.

  Standalone transactions update 64 distinct eight-byte keys. By default each
  command increments a counter. Set BYTES to a positive value to benchmark SET.
  LAST_BYTES overrides the final value size in a SET transaction to measure
  fallback. The replica workload always pipelines INCR on one counter.
  """
  alias Veidrodelis, as: V

  @batch_size 64

  def run do
    Logger.configure(level: :warning)
    interval = integer("INTERVAL", 1)
    ms = integer("MS", 1000)
    bytes = integer("BYTES", 0)
    last_bytes = integer("LAST_BYTES", bytes)

    unless (bytes == 0 and last_bytes == 0) or (bytes > 0 and last_bytes > 0) do
      raise "BYTES and LAST_BYTES must both be positive for SET or both zero for INCR"
    end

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

        {:ok, _} =
          V.start_link([id: :bench, backend: {:redis, [port: integer("PORT", 0)]}] ++ opts)

        wait(fn -> V.Redis.get_replication_state(:bench) == :streaming end)
        {redis, modes ++ ["replica"]}
      else
        {nil, modes}
      end

    IO.puts(
      "mode,readers,reads_s,updates_s,read_p50_us,read_p95_us,read_p99_us,drain_us,avg_batch,peak_queue"
    )

    for n <- String.split(System.get_env("READERS", "0,8,32"), ","), mode <- modes do
      source = if mode == "replica", do: :bench, else: store
      storage = V.read_source(source)
      if buffered, do: Vdr.TS.take_commit_stats(storage)
      counter = key <> ":n:" <> mode <> n
      commands = commands(mode, counter, bytes, last_bytes)
      write = writer(mode, store, commands, redis)
      parent = self()

      tasks =
        for _ <- 1..String.to_integer(n)//1 do
          Task.async(fn ->
            query(source, key)
            send(parent, :ready)
            warmup(source, key)
          end)
        end

      for _ <- tasks do
        receive do
          :ready -> :ok
        end
      end

      start = now()
      deadline = start + ms * 1000
      for task <- tasks, do: send(task.pid, {:go, deadline})
      {total, ticket} = produce(write, deadline, 0)
      sent = now()
      if ticket, do: :ok = V.await(ticket)

      if mode == "replica",
        do: wait(fn -> V.get(source, 0, counter) == {:ok, to_string(total)} end)

      finish = now()

      if mode != "replica" do
        expected = Integer.to_string(div(total, length(commands)))

        for command <- commands do
          case command do
            {:incr, k} -> {:ok, ^expected} = V.get(store, 0, k)
            {:set, k, value} -> {:ok, ^value} = V.get(store, 0, k)
          end
        end
      end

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
          [mode, n, round(count * 1000 / ms), round(total * 1_000_000 / (finish - start))] ++
            latency ++ [finish - sent, round(commands / max(commits, 1)), peak],
          ","
        )
      )

      if mode == "replica", do: Redix.command!(redis, ["DEL", counter])
    end

    if redis, do: Redix.command!(redis, ["DEL", key])
  end

  defp commands("replica", key, _, _), do: [{:incr, key}]

  defp commands(mode, _, bytes, last_bytes) do
    prefix = :crypto.strong_rand_bytes(6)
    count = if mode in ["tx", "async_tx"], do: @batch_size, else: 1

    for i <- 1..count do
      key = <<prefix::binary, i::16>>
      size = if i == @batch_size, do: last_bytes, else: bytes
      if size == 0, do: {:incr, key}, else: {:set, key, :binary.copy(<<i>>, size)}
    end
  end

  defp writer("replica", _, [{:incr, key}], redis) do
    size = integer("PIPELINE", 256)
    pipeline = List.duplicate(["INCR", key], size)

    fn ->
      Redix.pipeline!(redis, pipeline)
      {size, nil}
    end
  end

  defp writer(mode, store, [cmd | _] = batch, _) do
    case mode do
      "sync" ->
        fn ->
          {:ok, _} =
            case cmd do
              {:incr, key} -> V.incr(store, 0, key)
              {:set, key, value} -> V.set(store, 0, key, value)
            end

          {1, nil}
        end

      "async" ->
        fn ->
          {:ok, t} = V.write_async(store, 0, cmd)
          {1, t}
        end

      "tx" ->
        fn ->
          {:ok, _} = V.write_tx(store, 0, batch)
          {@batch_size, nil}
        end

      "async_tx" ->
        fn ->
          {:ok, t} = V.write_tx_async(store, 0, batch)
          {@batch_size, t}
        end
    end
  end

  defp produce(write, deadline, total) do
    {count, ticket} = write.()

    if now() < deadline,
      do: produce(write, deadline, total + count),
      else: {total + count, ticket}
  end

  # Keep readers active until timing starts so the producer cannot count
  # uncontended writes while the reader tasks are still starting.
  defp warmup(source, key) do
    receive do
      {:go, deadline} -> read(source, key, deadline, [])
    after
      0 ->
        query(source, key)
        warmup(source, key)
    end
  end

  defp query(source, key) do
    cursor = V.sscan(source, 0, key, encoding: :tuple, match: {{"a", "b"}, {"500", :"$1"}})
    {:ok, rows} = V.all(cursor)
    100 = length(rows)
  end

  defp read(source, key, deadline, samples) do
    start = now()
    query(source, key)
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
