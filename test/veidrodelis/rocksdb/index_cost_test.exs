defmodule Vdr.TS.RocksDB.IndexCostTest do
  use ExUnit.Case
  alias Vdr.TS.RocksDB, as: R
  alias Vdr.TS
  @tag :timing
  @tag :tmp_dir
  test "measure the cost of replacing sorted set scores", %{tmp_dir: path} do
    ts = TS.create()
    {:ok, db} = R.open(path)

    for pass <- 0..2 do
      samples =
        for start <- 0..65_535//128 do
          ops =
            for n <- start..(start + 127) do
              score = rem(n * 104_729 + pass * 733, 65_536) * 1.0
              {0, {:zadd, "scores", [{score, <<n::32>>}], []}}
            end

          marker = {"scores", <<pass, start::32>>, ""}
          {a, results} = :timer.tc(fn -> TS.tx(ts, ops) end, :nanosecond)
          assert Enum.all?(results, &match?({:ok, _}, &1))
          {b, :ok} = :timer.tc(fn -> R.commit(db, ops, marker) end, :nanosecond)
          {a, b}
        end

      {a, b} = Enum.unzip(samples)
      median = fn times -> Enum.at(Enum.sort(times), 256) / 1000 end
      IO.inspect(%{pass: pass, ts_us: median.(a), rocks_us: median.(b)}, label: "ZADD x128")
      assert {:ok, rows} = TS.zrangebyscore(ts, 0, "scores", 0.0, 65_535.0, true)
      assert length(rows) == 65_536
      assert {:ok, ^rows} = R.zrangebyscore(db, 0, "scores", 0.0, 65_535.0, true)
      :ok = R.flush(db)
    end

    :ok = TS.destroy(ts)
    :ok = R.close(db)
  end
end
