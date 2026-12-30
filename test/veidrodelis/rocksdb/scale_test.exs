defmodule Vdr.TS.RocksDB.ScaleTest do
  use ExUnit.Case
  alias Vdr.TS.RocksDB, as: R
  alias Vdr.TS
  @moduletag scale: true, tmp_dir: true, timeout: :infinity
  @options [direct_io: true, cache_mb: 128, jobs: 4]
  @rows 262_144

  test "measure replay, reopen and point reads with and without a writer", %{tmp_dir: path} do
    sizes = System.get_env("GIB", "1") |> String.split(",") |> Enum.map(&String.to_integer/1)
    assert sizes == Enum.sort(Enum.uniq(sizes)) and Enum.all?(sizes, &(&1 in 1..100))
    values = List.to_tuple(for _ <- 1..256, do: :crypto.strong_rand_bytes(4096))

    if System.get_env("SKIP_TS") != "1" do
      ts = TS.create()
      {ts_us, :ok} = :timer.tc(fn -> load({:ts, ts}, 0, @rows, values) end)
      IO.puts("TS 1 GiB load_us=#{ts_us} #{memory()}")
      measure({:ts, ts}, @rows, values)
      :ok = TS.destroy(ts)
      :erlang.garbage_collect()
    end

    IO.puts("Before RocksDB #{memory()}")

    try do
      Enum.reduce(sizes, {0, 0}, fn size, {previous, elapsed} ->
        limit = size * @rows
        {:ok, db} = R.open(path, @options)

        {us, :ok} =
          :timer.tc(fn ->
            load({:rocks, db}, previous, limit, values)
            :ok = R.flush(db)
          end)

        :ok = R.close(db)

        {restart, db} =
          :timer.tc(fn ->
            {:ok, db} = R.open(path, @options)
            {:ok, {"scale", <<^limit::64>>, ""}} = R.checkpoint(db)
            {:ok, <<_::binary-size(4096)>>} = R.get(db, 0, <<div(limit, 2)::64>>)
            db
          end)

        {space, 0} = System.cmd("du", ["-sk", path])

        IO.puts(
          "RocksDB #{size} GiB load_us=#{elapsed + us} restart_us=#{restart} disk_KiB=#{hd(String.split(space))} #{memory()}"
        )

        measure({:rocks, db}, limit, values)
        :ok = R.close(db)
        {limit, elapsed + us}
      end)
    after
      File.rm_rf!(path)
    end
  end

  defp load(store, start, stop, values) do
    Enum.each(start..(stop - 1)//256, fn base ->
      ops = for i <- 0..255, do: {0, {:set, <<base + i::64>>, elem(values, i)}}
      write(store, ops, base + 256)
    end)
  end

  defp write({:ts, db}, ops, _) do
    true = Enum.all?(TS.tx(db, ops), &match?({:ok, _}, &1))
  end

  defp write({:rocks, db}, ops, stop), do: :ok = R.commit(db, ops, {"scale", <<stop::64>>, ""})

  defp measure(store, limit, values) do
    :rand.seed(:exsss, {32, 24, 16})

    for mode <- [:uniform, :zipf] do
      requests =
        for _ <- 1..4 do
          for _ <- 1..4096 do
            rank = if mode == :uniform, do: :rand.uniform(limit) - 1, else: zipf(limit)
            <<rem(rank * 104_729, limit)::64>>
          end
        end

      for pass <- [:first, :repeat, :mixed] do
        before = io_bytes()
        writer = if pass == :mixed, do: Task.async(fn -> writer(store, limit, values, 0) end)

        {us, times} =
          :timer.tc(fn ->
            requests
            |> Enum.map(fn keys -> Task.async(fn -> Enum.map(keys, &read(store, &1)) end) end)
            |> Enum.flat_map(&Task.await(&1, :infinity))
          end)

        writes =
          if writer do
            send(writer.pid, :stop)
            Task.await(writer, :infinity)
          else
            0
          end

        sorted = Enum.sort(times)
        pct = for p <- [50, 95, 99], do: Enum.at(sorted, div(length(times) * p, 100)) / 1000

        IO.puts(
          "#{mode} #{pass} rps=#{div(length(times) * 1_000_000, us)} writes=#{writes} us=#{inspect(pct)} disk_read_MiB=#{div(io_bytes() - before, 1_048_576)} #{memory()}"
        )
      end
    end
  end

  # Rejection sampling for weights proportional to 1/rank.
  defp zipf(limit) do
    k = trunc(:math.exp(:rand.uniform() * :math.log(limit + 1)))

    if k <= limit and :rand.uniform() * 2 * k * :math.log(1 + 1 / k) <= 1,
      do: k - 1,
      else: zipf(limit)
  end

  defp read({kind, db}, key) do
    start = System.monotonic_time(:nanosecond)

    {:ok, <<_::binary-size(4096)>>} =
      if kind == :ts, do: TS.get(db, 0, key), else: R.get(db, 0, key)

    System.monotonic_time(:nanosecond) - start
  end

  defp writer(store, limit, values, n) do
    receive do
      :stop -> n
    after
      0 ->
        ops =
          for i <- 0..63,
              do: {0, {:set, <<rem(n + i, limit)::64>>, elem(values, rem(i + n + 1, 256))}}

        write(store, ops, limit)
        writer(store, limit, values, n + 64)
    end
  end

  defp stat(file, key) do
    [_, n] = Regex.run(~r/^#{key}:\s+(\d+)/m, File.read!(file))
    String.to_integer(n)
  end

  defp io_bytes, do: stat("/proc/self/io", "read_bytes")

  defp memory,
    do:
      "rss_MiB=#{div(stat("/proc/self/status", "VmRSS"), 1024)} host_cached_MiB=#{div(stat("/proc/meminfo", "Cached"), 1024)}"
end
