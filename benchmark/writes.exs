defmodule Writes do
  @moduledoc """
  Run `mix do compile --force + run benchmark/writes.exs` to build a release NIF.
  KEYS, OPS, BATCH and BYTES control the single-writer workload.
  INTERVAL defaults to 0. CORE_ONLY=1 skips Lua and extra scalar commands.
  Times are medians of five runs. Inputs and scripts are prepared before timing.
  """
  alias Veidrodelis, as: V

  def run do
    keys = integer("KEYS", 100_000)
    ops = integer("OPS", 100_000)
    batch = integer("BATCH", 8)
    bytes = integer("BYTES", 16)
    true = keys >= batch and ops >= batch and batch > 0 and bytes > 0
    Code.ensure_loaded!(V)
    interval = integer("INTERVAL", 0)
    opts = if function_exported?(V, :write_async, 3), do: [commit_interval: interval], else: []
    {:ok, store} = V.standalone_storage(opts)
    table = :ets.new(:writes, [:set, :public, write_concurrency: true])
    value = :binary.copy("x", bytes)

    IO.puts(
      "keys=#{keys} ops=#{ops} batch=#{batch} bytes=#{bytes} opts=#{inspect(opts)} (ns/update)"
    )

    for chunk <- Enum.chunk_every(1..keys, 1000) do
      pairs = for i <- chunk, do: {"key:#{i}", value}
      true = :ets.insert(table, pairs)
      {:ok, true} = V.mset(store, 0, pairs)
    end

    :rand.seed(:exsss, {1, 2, 3})
    inputs = Enum.map(Enum.take_random(1..keys, min(keys, max(batch, 4096))), &"key:#{&1}")
    singles = List.to_tuple(inputs)
    measure("ETS insert", ops, 1, singles, fn k -> true = :ets.insert(table, {k, value}) end)
    measure("V set", ops, 1, singles, fn k -> {:ok, true} = V.set(store, 0, k, value) end)

    :ets.insert(table, {"n", 0})
    {:ok, true} = V.set(store, 0, "n", "0")
    counter = fn _ -> :ets.update_counter(table, "n", 1) end
    measure("ETS update_counter", ops, 1, {nil}, counter)
    measure("V incr", ops, 1, {nil}, fn _ -> {:ok, _} = V.incr(store, 0, "n") end)

    batches = Enum.chunk_every(inputs, batch, batch, :discard)
    rows = List.to_tuple(for ks <- batches, do: for(k <- ks, do: {k, value}))
    commands = List.to_tuple(for ks <- batches, do: for(k <- ks, do: {:set, k, value}))
    measure("ETS insert list", ops, batch, rows, fn items -> true = :ets.insert(table, items) end)

    measure("ETS set loop", ops, batch, commands, fn items ->
      {:ok, Enum.map(items, fn {:set, k, v} -> {:ok, :ets.insert(table, {k, v})} end)}
    end)

    expected = {:ok, List.duplicate({:ok, true}, batch)}
    ^expected = V.write_tx(store, 0, elem(commands, 0))

    measure("V write_tx set", ops, batch, commands, fn items ->
      {:ok, _} = V.write_tx(store, 0, items)
    end)

    # ETS update_counter accepts a list only for updates to one object.
    increments =
      for i <- 1..batch do
        key = "counter:#{i}"
        true = :ets.insert(table, {key, 0})
        {:ok, true} = V.set(store, 0, key, "0")
        {:incr, key}
      end

    measure("ETS incr loop", ops, batch, {increments}, fn items ->
      {:ok, Enum.map(items, fn {:incr, k} -> {:ok, :ets.update_counter(table, k, 1)} end)}
    end)

    measure("V write_tx incr", ops, batch, {increments}, fn items ->
      {:ok, _} = V.write_tx(store, 0, items)
    end)

    expected = calls(div(ops, batch))

    for {:incr, key} <- increments do
      ^expected = :ets.lookup_element(table, key, 2)
      {:ok, value} = V.get(store, 0, key)
      ^expected = String.to_integer(value)
    end

    expected_count = :ets.lookup_element(table, "n", 2)
    {:ok, count} = V.get(store, 0, "n")
    ^expected_count = String.to_integer(count)

    unless System.get_env("CORE_ONLY") == "1", do: extra(store, batch, ops, value, expected_count)
  end

  defp extra(store, batch, ops, value, expected_count) do
    source = "local n; for i=1,#{batch} do n=ts.incr('n') end; return n"
    {:ok, compiled} = V.lua_load(store, source)

    for {label, script} <- [{"source", source}, {"compiled", compiled}] do
      measure("V Lua #{label}", ops, batch, {script}, fn script ->
        {:ok, _} = V.write_tx(store, 0, script)
      end)
    end

    total = expected_count + 2 * batch * calls(div(ops, batch))
    {:ok, count} = V.get(store, 0, "n")
    ^total = String.to_integer(count)

    measure("V decr", ops, 1, {nil}, fn _ -> {:ok, _} = V.decr(store, 0, "n") end)

    measure("V hsetnx (existing)", ops, 1, {nil}, fn _ ->
      {:ok, _} = V.hsetnx(store, 0, "h", "f", value)
    end)

    measure("V sadd (existing)", ops, 1, {nil}, fn _ ->
      {:ok, _} = V.sadd(store, 0, "s", ["m"])
    end)
  end

  defp integer(name, default), do: String.to_integer(System.get_env(name, to_string(default)))
  defp calls(n), do: 5 * n + min(n, 1000)

  defp measure(label, ops, batch, inputs, fun) do
    n = div(ops, batch)
    loop(min(n, 1000), inputs, fun)

    times =
      for _ <- 1..5 do
        start = System.monotonic_time(:nanosecond)
        loop(n, inputs, fun)
        (System.monotonic_time(:nanosecond) - start) / (n * batch)
      end

    IO.puts("#{String.pad_trailing(label, 22)} #{round(Enum.at(Enum.sort(times), 2))}")
  end

  defp loop(0, _, _), do: :ok

  defp loop(n, inputs, fun) do
    fun.(elem(inputs, rem(n, tuple_size(inputs))))
    loop(n - 1, inputs, fun)
  end
end

Writes.run()
