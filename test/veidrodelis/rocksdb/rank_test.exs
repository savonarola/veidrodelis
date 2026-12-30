defmodule Vdr.TS.RocksDB.RankTest do
  use ExUnit.Case
  alias Vdr.TS.RocksDB, as: R
  alias Vdr.TS
  @moduletag :tmp_dir

  test "exact ranks, ties, reverse traversal and missing members match TS", %{tmp_dir: path} do
    ts = TS.create()
    {:ok, db} = R.open(path)
    pairs = for i <- 0..512, do: {div(i, 3) - 80.0, <<i::16>>}
    ops = [{0, {:zadd, "z", pairs, []}}, {0, {:zrem, "z", [<<9::16>>]}}]
    TS.tx(ts, ops)
    :ok = R.commit(db, ops, {"s", "1", ""})
    reads = for {_, m} <- pairs, op <- [:zrank, :zrevrank], do: {op, "z", m}

    ranges =
      for {a, b} <- [{0, 1}, {5, 91}, {-6, -1}, {-999, -511}, {-2, 0}, {512, 900}],
          do: {:zrange, "z", a, b, true}

    commands =
      reads ++ ranges ++ [{:zcount, "z", -1.0, 1.0}, {:zcard, "z"}, {:zrank, "missing", "a"}]

    assert R.read_tx(db, 0, commands) == TS.read_tx(ts, 0, commands)
    :ok = TS.destroy(ts)
    :ok = R.close(db)
  end

  @tag :timing
  test "rank depth", %{tmp_dir: path} do
    {:ok, db} = R.open(path)

    for start <- 0..99_999//1000 do
      pairs = for n <- start..(start + 999), do: {n * 1.0, <<n::32>>}
      :ok = R.commit(db, [{0, {:zadd, "z", pairs, []}}], {"s", "1", ""})
    end

    :ok = R.flush(db)

    for start <- [0, 50_000, 99_980] do
      {us, _} =
        :timer.tc(fn ->
          for _ <- 1..30 do
            {:ok, [<<^start::32>> | _]} = R.zrange(db, 0, "z", start, start + 19, false)
          end
        end)

      IO.puts("ZRANGE #{start} +20: #{round(us / 30)} us")
    end

    :ok = R.close(db)
  end
end
