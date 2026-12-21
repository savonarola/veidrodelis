defmodule ConcurrentPoints do
  @moduledoc """
  Run `mix do compile --force + run benchmark/concurrent_points.exs`.
  READERS and WRITERS accept comma-separated process counts. MS sets the
  duration of each trial. RUNS sets the number of trials.

  Each process cycles through 4,096 independently sampled locations in the
  same 100,000-entry dataset. Both engines use the same seeded sequences.
  Readers time one call in 127. Write time includes the last commit.
  """
  alias Veidrodelis, as: V

  @size 100_000
  @initial <<0::128>>
  @stride 127

  def run do
    ms = String.to_integer(System.get_env("MS", "500"))
    runs = String.to_integer(System.get_env("RUNS", "3"))
    readers = counts("READERS", "1,2,4,8,16,32")
    writers = counts("WRITERS", "1,2,4")
    true = ms > 0 and runs > 0 and Enum.min(readers) > 0 and Enum.min(writers) >= 0

    IO.puts(
      "run,op,readers,writers,engine,reads_s,writes_s,p50_ns,p99_ns,samples,drain_us,over_100us_ppm"
    )

    for op <- [:get, :hget] do
      table = :ets.new(:points, [:public, :set, read_concurrency: true, write_concurrency: true])
      {:ok, store} = V.standalone_storage()

      for chunk <- Enum.chunk_every(1..@size, 1000) do
        rows = for i <- chunk, do: {key(op, i), @initial}
        true = :ets.insert(table, rows)
        commands = for {k, v} <- rows, do: command(k, v)
        {:ok, results} = V.write_tx(store, 0, commands)
        true = Enum.all?(results, &match?({:ok, _}, &1))
      end

      engines = [
        {:ets, fn k -> {:ok, :ets.lookup_element(table, k, 2)} end,
         fn k, v -> true = :ets.insert(table, {k, v}) end},
        {:vdr,
         fn
           {k, f} -> V.hget(store, 0, k, f)
           k -> V.get(store, 0, k)
         end, fn k, v -> {:ok, _} = V.write_async(store, 0, command(k, v)) end}
      ]

      for run <- 1..runs,
          r <- readers,
          w <- writers,
          {name, read, write} <- if(rem(run, 2) == 1, do: engines, else: Enum.reverse(engines)) do
        stats = measure(op, run, r, w, read, write, ms)
        IO.puts(Enum.join([run, op, r, w, name | stats], ","))
      end

      :ets.delete(table)
    end
  end

  defp counts(name, default) do
    System.get_env(name, default) |> String.split(",") |> Enum.map(&String.to_integer/1)
  end

  defp key(:get, i), do: "key:#{i}"
  defp key(:hget, i), do: {"hash:#{div(i - 1, 32)}", "f:#{rem(i - 1, 32)}"}
  defp command({k, f}, v), do: {:hset, k, f, v}
  defp command(k, v), do: {:set, k, v}
  defp now, do: System.monotonic_time(:nanosecond)

  defp measure(op, run, r, w, read, write, ms) do
    parent = self()

    tasks =
      for id <- 1..(r + w) do
        Task.async(fn ->
          reader = id <= r
          seed = if reader, do: id, else: id - r
          :rand.seed(:exsss, {run, seed, if(reader, do: 1, else: 2)})
          keys = List.to_tuple(for _ <- 1..4096, do: key(op, :rand.uniform(@size)))
          for i <- 0..127, do: {:ok, <<_::128>>} = read.(elem(keys, i))
          send(parent, :ready)

          receive do
            {:go, deadline} when reader -> reads(read, keys, deadline, 0, [])
            {:go, deadline} -> writes(write, keys, deadline, 0, seed)
          end
        end)
      end

    for _ <- tasks do
      receive do
        :ready -> :ok
      end
    end

    start = now()
    deadline = start + ms * 1_000_000
    for task <- tasks, do: send(task.pid, {:go, deadline})
    {rs, ws} = tasks |> Task.await_many(:infinity) |> Enum.split(r)
    samples = rs |> Enum.flat_map(&elem(&1, 2)) |> Enum.sort() |> List.to_tuple()
    n = tuple_size(samples)
    p = fn pct -> elem(samples, div(n * pct - 1, 100)) end
    drain = ws |> Enum.map(&elem(&1, 2)) |> Enum.max(fn -> 0 end)
    slow = Enum.count(Tuple.to_list(samples), &(&1 > 100_000))

    [
      rate(rs, start),
      rate(ws, start),
      p.(50),
      p.(99),
      n,
      div(drain, 1000),
      round(slow * 1_000_000 / n)
    ]
  end

  defp rate([], _), do: 0

  defp rate(rows, start) do
    count = rows |> Enum.map(&elem(&1, 0)) |> Enum.sum()
    stop = rows |> Enum.map(&elem(&1, 1)) |> Enum.max()
    round(count * 1_000_000_000 / (stop - start))
  end

  defp reads(read, keys, deadline, count, samples) do
    k = elem(keys, rem(count, tuple_size(keys)))
    start = now()
    {:ok, <<_::128>>} = read.(k)
    finish = now()
    samples = [finish - start | samples]

    if finish >= deadline do
      {count + 1, finish, samples}
    else
      untimed(read, keys, count + 1, @stride - 1)
      reads(read, keys, deadline, count + @stride, samples)
    end
  end

  defp untimed(_, _, _, 0), do: :ok

  defp untimed(read, keys, i, left) do
    {:ok, <<_::128>>} = read.(elem(keys, rem(i, tuple_size(keys))))
    untimed(read, keys, i + 1, left - 1)
  end

  defp writes(write, keys, deadline, count, id) do
    result = write.(elem(keys, rem(count, tuple_size(keys))), <<id::64, count::64>>)
    sent = now()

    if sent < deadline do
      writes(write, keys, deadline, count + 1, id)
    else
      case result do
        true ->
          {count + 1, sent, 0}

        {:ok, ticket} ->
          :ok = V.await(ticket)
          {:ok, _} = V.result(ticket)
          finish = now()
          {count + 1, finish, finish - sent}
      end
    end
  end
end

ConcurrentPoints.run()
