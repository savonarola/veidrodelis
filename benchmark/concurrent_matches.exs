defmodule ConcurrentMatches do
  @moduledoc """
  Run `mix do compile --force + run benchmark/concurrent_matches.exs`.
  For a shorter run, use:

      READERS=1,4 CASES=prefix,nested KINDS=set MS=500 mix run benchmark/concurrent_matches.exs

  GROUPS=100 and ROWS=20 control the dataset. PAGE=512 controls paged reads.
  Compare `one_shot` (sall, hall or zall) with `paged` (a fresh cursor and all/2).
  Both examine up to PAGE entries per storage read.
  MS=250 sets the duration per measurement. Increase it for tail latency.
  READERS, CASES, KINDS and LOADS accept comma-separated subsets of the defaults.
  One reader is always measured first to calculate scaling.

  Each operation builds a pattern and returns all results. The integer case
  also measures a reused paged cursor for fixed prefixes. ETS uses ordered_set
  with read_concurrency. Set ETS_WRITE_CONCURRENCY=true to enable concurrent
  writes. The set baseline wraps each key in a one-element row.
  Hash and sorted set baselines store the value or score in the second column.
  WRITERS sets the number of producers for both engines (default 1).
  Each alternately inserts and removes its own nonmatching key in the same index.
  Veidrodelis submits both commands asynchronously and waits for the last
  removal before stopping the clock. Set WRITER=sync for regression tests.
  Writes/s counts both operations. Ratios compare read throughput.
  """
  alias Veidrodelis, as: V
  alias Vdr.Tuple, as: T

  def run do
    groups = positive("GROUPS", 100)
    rows = positive("ROWS", 20)
    page = positive("PAGE", 512)
    duration = positive("MS", 250) * 1_000_000
    readers = String.split(System.get_env("READERS", "1,2,4,8,16,32"), ",")
    readers = Enum.uniq([1 | Enum.map(readers, &String.to_integer/1)])
    if Enum.any?(readers, &(&1 < 1)), do: raise("READERS must be positive")
    cases = select("CASES", ~w(integer prefix nested repeated full projection object miss))
    kinds = select("KINDS", ~w(set hash zset))
    loads = select("LOADS", ~w(hot random hot+writer random+writer))
    writers = positive("WRITERS", 1)
    mode = System.get_env("WRITER", "async")
    unless mode in ["async", "sync"], do: raise("WRITER must be async or sync")

    concurrent =
      case System.get_env("ETS_WRITE_CONCURRENCY", "false") do
        "true" -> true
        "false" -> false
        _ -> raise "ETS_WRITE_CONCURRENCY must be true or false"
      end

    IO.puts("# #{groups * rows} rows, page=#{page}, #{div(duration, 1_000_000)} ms per run")
    IO.puts("# ETS ordered_set, read_concurrency=true, write_concurrency=#{concurrent}")
    IO.puts("# writers=#{writers}, Veidrodelis writer=#{mode}")

    IO.puts(
      "kind,case,load,readers,engine,reads_s,writes_s,p50_us,p95_us,p99_us,scale,vs_ets,samples,writers"
    )

    for kind <- kinds, {shape, scenarios} <- Enum.group_by(cases, &shape/1) do
      table =
        :ets.new(:matches, [
          :ordered_set,
          :public,
          read_concurrency: true,
          write_concurrency: concurrent
        ])

      {:ok, store} = V.standalone_storage()
      load(store, table, kind, groups, rows, shape)
      keys = for id <- 1..writers, do: {"writer:#{id}"}
      write = for key <- keys, do: writer(store, kind, mode, T.pack(key))

      ets_write =
        for key <- keys do
          row = entry(kind, key)

          fn ->
            true = :ets.insert_new(table, row)
            true = :ets.delete(table, key)
          end
        end

      for scenario <- scenarios do
        engines = [
          {"ets", fn key -> ets(table, kind, scenario, key) end, ets_write},
          {"paged", fn key -> read(cursor(store, kind, scenario, key), page) end, write},
          {"atomic", fn key -> read(cursor(store, kind, scenario, key), :infinity) end, write}
        ]

        direct = fn key -> one_shot(store, kind, scenario, key, page) end
        engines = engines ++ [{"one_shot", direct, write}]
        hot = Integer.to_string(div(groups + 1, 2))

        for load <- loads, scenario != "projection" or not String.starts_with?(load, "random") do
          writing = String.ends_with?(load, "+writer")
          fixed = if String.starts_with?(load, "hot"), do: hot

          engines =
            if scenario == "integer" and fixed != nil do
              prepared = cursor(store, kind, scenario, hot)
              engines ++ [{"reused", fn ^hot -> read(prepared, page) end, write}]
            else
              engines
            end

          verify(engines, kind, scenario, hot, groups, rows)

          for n <- readers, reduce: %{} do
            singles ->
              results =
                for {name, read, update} <- engines do
                  producers = if writing, do: update, else: []
                  {name, measure(n, duration, read, producers, fixed, groups)}
                end

              rates = Map.new(results, fn {name, stats} -> {name, stats.rate} end)
              baseline = if n == 1, do: rates, else: singles

              for {name, stats} <- results do
                fields =
                  [kind, scenario, load, n, name, round(stats.rate), round(stats.writes)] ++
                    stats.latency ++
                    [
                      Float.round(stats.rate / baseline[name], 3),
                      Float.round(stats.rate / rates["ets"], 3),
                      stats.count,
                      if(writing, do: writers, else: 0)
                    ]

                IO.puts(Enum.join(fields, ","))
              end

              baseline
          end
        end
      end

      :ets.delete(table)
    end
  end

  defp positive(name, default) do
    n = String.to_integer(System.get_env(name, to_string(default)))
    if n < 1, do: raise("#{name} must be positive")
    n
  end

  defp select(name, choices) do
    values = String.split(System.get_env(name, Enum.join(choices, ",")), ",")

    if values -- choices != [],
      do: raise("invalid #{name}: choose from #{Enum.join(choices, ",")}")

    values
  end

  defp entry("set", key), do: {key}
  defp entry("hash", key), do: {key, "v"}
  defp entry("zset", key), do: {key, 1.0}

  defp shape("integer"), do: :integer
  defp shape("nested"), do: :nested
  defp shape(_), do: :flat

  defp load(store, table, kind, groups, rows, shape) do
    for i <- 1..groups do
      group = to_string(i)

      terms =
        for j <- 1..rows do
          case shape do
            :integer -> {group, j}
            :nested -> {{"a", "b"}, {group, to_string(j)}}
            :flat -> {group, to_string(j), to_string(j), group}
          end
        end

      true = :ets.insert(table, Enum.map(terms, &entry(kind, &1)))
      packed = Enum.map(terms, &T.pack/1)

      {:ok, ^rows} =
        case kind do
          "set" -> V.sadd(store, 0, kind, packed)
          "hash" -> V.hset(store, 0, kind, Enum.map(packed, &{&1, "v"}))
          "zset" -> V.zadd(store, 0, kind, Enum.map(packed, &{1, &1}))
        end
    end
  end

  defp writer(store, kind, "async", key) do
    {insert, remove} =
      case kind do
        "set" -> {{:sadd, kind, [key]}, {:srem, kind, [key]}}
        "hash" -> {{:hset, kind, key, "v"}, {:hdel, kind, [key]}}
        "zset" -> {{:zadd, kind, [{1, key}]}, {:zrem, kind, [key]}}
      end

    fn ->
      {:ok, added} = V.write_async(store, 0, insert)
      {:ok, removed} = V.write_async(store, 0, remove)
      {added, removed}
    end
  end

  defp writer(store, kind, "sync", key) do
    {insert, remove} =
      case kind do
        "set" ->
          {fn -> V.sadd(store, 0, kind, [key]) end, fn -> V.srem(store, 0, kind, [key]) end}

        "hash" ->
          {fn -> V.hset(store, 0, kind, key, "v") end, fn -> V.hdel(store, 0, kind, [key]) end}

        "zset" ->
          {fn -> V.zadd(store, 0, kind, [{1, key}]) end, fn -> V.zrem(store, 0, kind, [key]) end}
      end

    fn ->
      {:ok, 1} = insert.()
      {:ok, 1} = remove.()
      true
    end
  end

  defp pattern("integer", key), do: {key, :"$1"}
  defp pattern("nested", key), do: {{"a", "b"}, {key, :"$1"}}
  defp pattern("repeated", key), do: {key, :"$1", :"$1", :_}
  defp pattern("full", key), do: {:_, :"$1", :_, key}
  defp pattern("projection", _), do: {:"$1", :"$2", :"$3", :"$4"}
  defp pattern("miss", key), do: {key <> "!", :"$1", :_, :_}
  defp pattern("object", key), do: {key, :_, :_, :_}
  defp pattern("prefix", key), do: {key, :"$1", :_, :_}

  defp one_shot(store, kind, scenario, key, page) do
    pattern = pattern(scenario, key)
    filter = if scenario == "object", do: :match_object, else: :match

    {:ok, results} =
      case kind do
        "set" ->
          V.sall(store, 0, kind, [{filter, pattern}, encoding: :tuple, limit: page])

        "hash" ->
          V.hall(store, 0, kind, [
            {filter, {pattern, :_}},
            encoding: {:tuple, :binary},
            limit: page
          ])

        "zset" ->
          V.zall(store, 0, kind, [{filter, {pattern, :_}}, encoding: :tuple, limit: page])
      end

    results
  end

  defp ets(table, kind, scenario, key) do
    p = pattern(scenario, key)
    row = if kind == "set", do: {p}, else: {p, :_}
    if scenario == "object", do: :ets.match_object(table, row), else: :ets.match(table, row)
  end

  defp cursor(store, kind, scenario, key) do
    p = pattern(scenario, key)
    filter = if scenario == "object", do: :match_object, else: :match

    case kind do
      "set" -> V.sscan(store, 0, kind, [{filter, p}, encoding: :tuple])
      "hash" -> V.hscan(store, 0, kind, [{filter, {p, :_}}, encoding: {:tuple, :binary}])
      "zset" -> V.zscan(store, 0, kind, [{filter, {p, :_}}, encoding: :tuple])
    end
  end

  defp read(cursor, limit) do
    {:ok, results} = V.all(cursor, limit: limit)
    results
  end

  defp verify([{"ets", ets, _} | scans], kind, scenario, key, groups, rows) do
    expected = ets.(key)

    expected =
      if {kind, scenario} == {"set", "object"},
        do: Enum.map(expected, &elem(&1, 0)),
        else: expected

    count =
      case scenario do
        "miss" -> 0
        "projection" -> groups * rows
        _ -> rows
      end

    ^count = length(expected)
    for {_, read, _} <- scans, do: ^expected = read.(key)
  end

  defp measure(n, duration, read, producers, fixed, groups) do
    parent = self()

    readers =
      for id <- 1..n do
        Task.async(fn ->
          :rand.seed(:exsss, {id, 2, 3})
          send(parent, :ready)

          receive do
            {:start, deadline} -> sample(read, fixed, groups, deadline, [])
          end
        end)
      end

    updaters =
      for writer <- producers do
        Task.async(fn ->
          send(parent, :ready)

          receive do
            {:start, deadline} -> update(writer, deadline, 0)
          end
        end)
      end

    tasks = readers ++ updaters

    for _ <- tasks do
      receive do
        :ready -> :ok
      end
    end

    start = System.monotonic_time(:nanosecond)
    for task <- tasks, do: send(task.pid, {:start, start + duration})
    results = Task.await_many(readers, :infinity)

    {writes, stopped} =
      updaters
      |> Task.await_many(:infinity)
      |> Enum.reduce({0, start + duration}, fn {count, finish}, {total, last} ->
        {total + count, max(last, finish)}
      end)

    finish = results |> Enum.map(&elem(&1, 0)) |> Enum.max()
    samples = results |> Enum.flat_map(&elem(&1, 1)) |> Enum.sort() |> List.to_tuple()
    count = tuple_size(samples)
    latency = for p <- [50, 95, 99], do: elem(samples, div(count * p - 1, 100)) / 1000

    %{
      rate: count * 1.0e9 / (finish - start),
      writes: writes * 1.0e9 / (stopped - start),
      latency: latency,
      count: count
    }
  end

  defp sample(read, fixed, groups, deadline, samples) do
    key = fixed || Integer.to_string(:rand.uniform(groups))
    start = System.monotonic_time(:nanosecond)
    read.(key)
    finish = System.monotonic_time(:nanosecond)
    samples = [finish - start | samples]

    if finish < deadline,
      do: sample(read, fixed, groups, deadline, samples),
      else: {finish, samples}
  end

  defp update(writer, deadline, count) do
    result = writer.()
    finish = System.monotonic_time(:nanosecond)

    cond do
      finish < deadline ->
        update(writer, deadline, count + 2)

      result == true ->
        {count + 2, finish}

      true ->
        {added, removed} = result
        :ok = V.await(removed)
        {:ok, 1} = V.result(added)
        {:ok, 1} = V.result(removed)
        {count + 2, System.monotonic_time(:nanosecond)}
    end
  end
end

ConcurrentMatches.run()
