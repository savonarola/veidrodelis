defmodule Vdr.TS.RocksDB.ComparisonTest do
  use ExUnit.Case
  alias Vdr.TS.RocksDB, as: R
  alias Vdr.TS

  @rows 65_536
  @batch 128
  @tag :timing
  @tag :tmp_dir
  @tag timeout: 180_000
  test "compare the same writes and warm reads against release TS", %{tmp_dir: path} do
    ts = TS.create()
    {:ok, db} = R.open(path)
    IO.puts("\noperation | TS us | RocksDB us | ratio")

    for kind <- [:set, :hset, :wide] do
      samples =
        for start <- 0..(@rows - 1)//@batch do
          ops = for n <- start..(start + @batch - 1), do: operation(kind, n)
          marker = {"bench", <<start::32>>, Atom.to_string(kind)}
          {ts_ns, results} = :timer.tc(fn -> TS.tx(ts, ops) end, :nanosecond)
          assert Enum.all?(results, &match?({:ok, _}, &1))
          {rocks_ns, :ok} = :timer.tc(fn -> R.commit(db, ops, marker) end, :nanosecond)
          {ts_ns, rocks_ns}
        end

      report("#{kind} x#{@batch}", samples, 1)
    end

    :ok = R.close(db)
    {:ok, db} = R.open(path)
    assert {:ok, {"bench", <<65_408::32>>, "wide"}} = R.checkpoint(db)

    :rand.seed(:exsss, {42, 17, 91})
    indices = for _ <- 1..8192, do: :rand.uniform(@rows) - 1
    keys = Enum.map(indices, &<<&1::32>>)
    fields = Enum.map(indices, fn n -> {<<div(n, 256)::32>>, <<rem(n, 256)::32>>} end)
    compare("GET", keys, &TS.get(ts, 0, &1), &R.get(db, 0, &1))

    compare("HGET", fields, fn {k, f} -> TS.hget(ts, 1, k, f) end, fn {k, f} ->
      R.hget(db, 1, k, f)
    end)

    for width <- [4, 16, 64, 256] do
      requests =
        for n <- Enum.take(indices, div(32768, width)) do
          names = for i <- 0..(width - 1), do: <<rem(n + i * 31, 256)::32>>
          {<<div(n, 256)::32>>, names}
        end

      compare("HMGET #{width}", requests, fn {k, fs} -> TS.hmget(ts, 1, k, fs) end, fn {k, fs} ->
        R.hmget(db, 1, k, fs)
      end)
    end

    mixed = for i <- 0..15, do: <<i * 32::32>>
    hashes = for n <- Enum.take(indices, 2048), do: <<div(n, 256)::32>>

    compare(
      "HMGET 16 half missing",
      hashes,
      &TS.hmget(ts, 1, &1, mixed),
      &R.hmget(db, 1, &1, mixed)
    )

    for size <- [10, 100, 1000] do
      cursors = for n <- Enum.take(indices, div(30000, size)), do: <<rem(n, @rows - size)::32>>
      compare("NEXT #{size}", cursors, &TS.next(ts, 0, &1, size), &R.next(db, 0, &1, size))

      compare(
        "HNEXT #{size}",
        cursors,
        &TS.hnext(ts, 2, "wide", &1, size),
        &R.hnext(db, 2, "wide", &1, size)
      )
    end

    prefixes = for p <- 0..255, do: <<p::24>>

    compare(
      "SCAN prefix 256",
      prefixes,
      &Veidrodelis.all({Vdr.Store, ts}, 0, prefix: &1),
      &R.first(db, 0, 256, prefix: &1)
    )

    compare(
      "HSCAN prefix 256",
      prefixes,
      &Veidrodelis.hall({Vdr.Store, ts}, 2, "wide", prefix: &1),
      &R.hfirst(db, 2, "wide", 256, prefix: &1)
    )

    :ok = R.close(db)
    :ok = TS.destroy(ts)
  end

  defp operation(:set, n), do: {0, {:set, <<n::32>>, value(n)}}
  defp operation(:hset, n), do: {1, {:hset, <<div(n, 256)::32>>, <<rem(n, 256)::32>>, value(n)}}
  defp operation(:wide, n), do: {2, {:hset, "wide", <<n::32>>, value(n)}}
  defp value(n), do: :crypto.hash(:sha512, <<n::32>>)

  defp compare(label, inputs, ts, rocks) do
    Enum.each(inputs, fn input ->
      assert {:ok, expected} = ts.(input)
      assert {:ok, ^expected} = rocks.(input)
    end)

    samples =
      for round <- 1..5 do
        if rem(round, 2) == 1 do
          {time(inputs, ts), time(inputs, rocks)}
        else
          r = time(inputs, rocks)
          {time(inputs, ts), r}
        end
      end

    report(label, samples, length(inputs))
  end

  defp time(inputs, read) do
    {ns, :ok} = :timer.tc(fn -> Enum.each(inputs, read) end, :nanosecond)
    ns
  end

  defp report(label, samples, calls) do
    {ts, rocks} = Enum.unzip(samples)
    median = fn times -> Enum.at(Enum.sort(times), div(length(times), 2)) / calls / 1000 end
    a = median.(ts)
    b = median.(rocks)
    IO.puts("#{label} | #{Float.round(a, 3)} | #{Float.round(b, 3)} | #{Float.round(b / a, 2)}")
  end
end
