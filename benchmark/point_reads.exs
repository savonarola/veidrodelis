defmodule PointReads do
  @moduledoc """
  Run with `mix do compile --force + run benchmark/point_reads.exs`.
  Set KEYS, BYTES, FIELDS, BATCH, COMMAND, READERS (comma-separated), OPS,
  HIT_PERCENT, SAMPLES and HOT=1 to change the workload.
  COMMAND=member compares random tuple hits in an ETS ordered_set with
  sismember using prepacked members or packing on each call.
  """
  alias Vdr.{Registry, TS}

  def run do
    if System.get_env("COMMAND") == "member", do: membership(), else: points()
  end

  defp membership do
    {:ok, store} = Veidrodelis.standalone_storage()
    table = :ets.new(:members, [:ordered_set, read_concurrency: true])
    member = fn i -> {div(i, 1000), rem(i, 1000)} end

    for group <- 0..99 do
      terms = for id <- 0..999, do: {group, id}
      true = :ets.insert(table, Enum.map(terms, &{&1}))
      {:ok, 1000} = Veidrodelis.sadd(store, 0, "s", Enum.map(terms, &Vdr.Tuple.pack/1))
    end

    :rand.seed(:exsss, {1, 2, 3})
    terms = for _ <- 1..4096, do: member.(:rand.uniform(100_000) - 1)
    packed = Enum.map(terms, &Vdr.Tuple.pack/1)
    lookup = fn bytes -> Veidrodelis.sismember(store, 0, "s", bytes) end
    ets = fn term -> {:ok, :ets.member(table, term)} end

    for term <- [{100, 0} | terms] do
      expected = ets.(term)
      ^expected = lookup.(Vdr.Tuple.pack(term))
    end

    for n <- String.split(System.get_env("READERS", "1,8"), ",") do
      readers = String.to_integer(n)
      ops = integer("OPS", 300_000)
      inputs = List.to_tuple(terms)
      IO.puts("#{readers} readers, 100000 members")
      measure("ETS member", readers, ops, inputs, {:ok, true}, ets)
      measure("V prepacked", readers, ops, List.to_tuple(packed), {:ok, true}, lookup)
      measure("V pack + lookup", readers, ops, inputs, {:ok, true}, &lookup.(Vdr.Tuple.pack(&1)))
    end
  end

  defp points do
    count = integer("KEYS", 100_000)
    batch = integer("BATCH", 8)
    fields = integer("FIELDS", 32)
    operation = System.get_env("COMMAND", "get")
    ops = integer("OPS", 100_000)
    hits = integer("HIT_PERCENT", 100)

    if hits not in 0..100 or batch < 1 or ops < batch or count < 1 or fields < 1,
      do: raise(ArgumentError, "invalid workload")

    value = :binary.copy("x", integer("BYTES", 16))
    {:ok, {Vdr.Store, storage} = store} = Veidrodelis.standalone_storage()
    table = :ets.new(:reads, [:set, read_concurrency: true])
    start = System.monotonic_time(:millisecond)

    1..count
    |> Stream.chunk_every(1000)
    |> Enum.each(fn chunk ->
      commands =
        Enum.flat_map(chunk, fn i ->
          key = "key:#{i}"
          hash = "hash:#{div(i, fields)}"
          field = "f:#{rem(i, fields)}"
          :ets.insert(table, [{key, value}, {{hash, field}, value}])
          [{0, {:set, key, value}}, {0, {:hset, hash, field, value}}]
        end)

      true = Enum.all?(TS.tx(storage, commands), &match?({:ok, _}, &1))
    end)

    IO.puts("Load (ETS + TS): #{System.monotonic_time(:millisecond) - start} ms")

    :ok =
      Registry.register(self(), :bench, %Vdr.Handle{
        callback_module: Vdr.Projection.Storage,
        pid: self(),
        handle_state: %{pid: self(), ts_storage: storage, ready: true}
      })

    :rand.seed(:exsss, {1, 2, 3})

    inputs =
      for _ <- 1..max(batch, 4096) do
        i = if System.get_env("HOT") == "1", do: 1, else: :rand.uniform(count)
        i = if hits == 100 or :rand.uniform(100) <= hits, do: i, else: i + count
        {"key:#{i}", "hash:#{div(i, fields)}", "f:#{rem(i, fields)}"}
      end

    singles = List.to_tuple(inputs)

    lists =
      inputs
      |> Enum.chunk_every(batch, batch, :discard)
      |> Enum.map(fn items ->
        Enum.map(items, fn {key, hash, field} ->
          case operation do
            "get" -> {:get, key}
            "hget" -> {:hget, hash, field}
            "mixed" -> if :rand.uniform(2) == 1, do: {:get, key}, else: {:hget, hash, field}
          end
        end)
      end)
      |> List.to_tuple()

    {:ok, handle} = Veidrodelis.handle(:bench)
    targets = [{"standalone", store}, {"ID", :bench}, {"handle", handle}]
    ets_get = fn {k, _, _} -> {:ok, :ets.lookup_element(table, k, 2, nil)} end
    ets_hget = fn {_, k, f} -> {:ok, :ets.lookup_element(table, {k, f}, 2, nil)} end

    ets_list = fn cmds ->
      {:ok,
       Enum.map(cmds, fn
         {:get, k} -> {:ok, :ets.lookup_element(table, k, 2, nil)}
         {:hget, k, f} -> {:ok, :ets.lookup_element(table, {k, f}, 2, nil)}
       end)}
    end

    field_list = for i <- 0..(batch - 1), do: "f:#{rem(i, fields)}"

    ets_hmget = fn {_, k, _} ->
      {:ok, Enum.map(field_list, fn field -> :ets.lookup_element(table, {k, field}, 2, nil) end)}
    end

    for n <- String.split(System.get_env("READERS", "1,4,8"), ",") do
      readers = String.to_integer(n)

      IO.puts(
        "#{n} readers, #{count} keys, #{fields} fields, #{byte_size(value)} bytes, #{operation} batch #{batch}"
      )

      for {label, inputs, iterations, baseline, operation} <- [
            {"GET", singles, ops, ets_get,
             fn target, {k, _, _} -> Veidrodelis.get(target, 0, k) end},
            {"HGET", singles, ops, ets_hget,
             fn target, {_, k, f} -> Veidrodelis.hget(target, 0, k, f) end},
            {"HMGET", singles, div(ops, batch), ets_hmget,
             fn target, {_, k, _} -> Veidrodelis.hmget(target, 0, k, field_list) end},
            {"list", lists, div(ops, batch), ets_list,
             fn target, cmds -> Veidrodelis.read_tx(target, 0, cmds) end}
          ] do
        expected = baseline.(elem(inputs, 0))
        measure("ETS #{label}", readers, iterations, inputs, expected, baseline)

        for {name, target} <- targets do
          measure(
            "#{name} #{label}",
            readers,
            iterations,
            inputs,
            expected,
            &operation.(target, &1)
          )
        end
      end
    end
  end

  defp integer(name, default), do: String.to_integer(System.get_env(name, to_string(default)))

  defp measure(label, readers, ops, inputs, expected, read) do
    parent = self()

    tasks =
      for i <- 1..readers do
        Task.async(fn ->
          ^expected = read.(elem(inputs, 0))
          loop(2000, inputs, i, read)
          send(parent, :ready)

          receive do
            :go -> loop(ops, inputs, i * 107, read)
          end
        end)
      end

    for _ <- tasks do
      receive do
        :ready -> :ok
      end
    end

    start = System.monotonic_time(:nanosecond)
    Enum.each(tasks, &send(&1.pid, :go))
    Task.await_many(tasks, :infinity)
    elapsed = System.monotonic_time(:nanosecond) - start
    rate = round(ops * readers * 1_000_000_000 / elapsed)

    IO.puts(
      "#{label}: #{round(elapsed / ops / readers)} ns/op (inverse throughput), #{rate} calls/s"
    )

    samples = integer("SAMPLES", 0)

    if readers == 1 and samples > 0 do
      times =
        for i <- 1..samples do
          input = elem(inputs, rem(i, tuple_size(inputs)))
          start = System.monotonic_time(:nanosecond)
          read.(input)
          System.monotonic_time(:nanosecond) - start
        end
        |> Enum.sort()

      IO.puts(
        "  timed calls including clock overhead: p50 #{Enum.at(times, div(samples, 2))} ns, p99 #{Enum.at(times, div(samples * 99, 100))} ns"
      )
    end
  end

  defp loop(0, _, _, _), do: :ok

  defp loop(n, inputs, i, read) do
    read.(elem(inputs, rem(i, tuple_size(inputs))))
    loop(n - 1, inputs, i + 1, read)
  end
end

PointReads.run()
