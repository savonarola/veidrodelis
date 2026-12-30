defmodule Vdr.TS.RocksDB.CollectionsTest do
  use ExUnit.Case, async: true
  alias Vdr.TS.RocksDB, as: R
  alias Vdr.TS
  @moduletag :tmp_dir

  test "replacement scans committed and pending indexes across pages and rolls back on error", %{
    tmp_dir: path
  } do
    {:ok, db} = R.open(path)
    original = for n <- 1..300, do: {n * 1.0, <<n::16>>}
    marker = {"s", "1", ""}
    :ok = R.commit(db, [{0, {:zadd, "z", original, []}}, {1, {:zadd, "z", original, []}}], marker)
    :ok = R.flush(db)

    replace = [
      {0, {:zadd, "z", [{-1.0, <<1::16>>}, {301.0, "pending"}], []}},
      {0, {:del, ["z"]}},
      {0, {:zadd, "z", [{2.0, "new"}], []}}
    ]

    assert {:error, :wrongtype} =
             R.commit(db, replace ++ [{0, {:lpop, "z"}}], {"s", "2", ""})

    assert {:ok, ^marker} = R.checkpoint(db)
    assert {:ok, rows} = R.zrangebyscore(db, 0, "z", -1.0, 301.0, true)
    assert rows == Enum.map(original, fn {score, member} -> {member, score} end)
    assert :ok = R.commit(db, replace, {"s", "2", ""})
    assert {:ok, [{"new", 2.0}]} = R.zrangebyscore(db, 0, "z", -1.0, 301.0, true)
    assert {:ok, nil} = R.zscore(db, 0, "z", "pending")
    assert {:ok, nil} = R.zscore(db, 0, "z", <<1::16>>)
    assert {:ok, ^rows} = R.zrangebyscore(db, 1, "z", -1.0, 301.0, true)
    :ok = R.close(db)
  end

  test "collection mutations see prior operations and match TS after restart", %{tmp_dir: path} do
    ts = TS.create()
    {:ok, db} = R.open(path)

    batches = [
      [
        {:sadd, "s", ["c", "b", "a", "b", <<255>>]},
        {:srem, "s", ["c", "c"]},
        {:zadd, "z", [{-2.0, "c"}, {-1.0, "z"}, {3.0, "c"}, {1.0, "b"}], []},
        {:lpush, "l", ["b", "a"]},
        {:rpush, "l", ["c", "d"]}
      ],
      [
        {:zadd, "z", [{1.0, "c"}, {1.0, "a"}, {-0.0, "x"}], []},
        {:zrem, "z", ["b", "b"]},
        {:lpop, "l"},
        {:rpop, "l"},
        {:lpush, "l", ["head"]},
        {:srem, "s", ["b"]},
        {:sadd, "s", ["aa"]}
      ]
    ]

    for batch <- batches do
      ops = Enum.map(batch, &{0, &1})
      assert :ok = R.commit(db, ops, {"src", "1", ""})
      assert Enum.all?(TS.tx(ts, ops), &match?({:ok, _}, &1))
    end

    :ok = R.close(db)
    {:ok, db} = R.open(path)

    reads = [
      {:sfirst, "s", 8},
      {:snext, "s", "a", 2},
      {:sismember, "s", "b"},
      {:zscore, "z", "c"},
      {:zscore, "z", "b"},
      {:zrangebyscore, "z", -1.0, 1.0, true},
      {:zrangebyscore, "z", 0.0, 10.0, false},
      {:lrange, "l", 0, -1},
      {:lrange, "l", -2, -1}
    ]

    assert R.read_tx(db, 0, reads) == TS.read_tx(ts, 0, reads)
    assert {:ok, ["head", "b", "c"]} = R.lrange(db, 0, "l", 0, -1)
    assert {:ok, [{"a", 1.0}, {"c", 1.0}]} = R.zrangebyscore(db, 0, "z", 1.0, 1.0, true)
    assert {:ok, ["a", "aa", <<255>>]} = R.sfirst(db, 0, "s", 10)
    :ok = TS.destroy(ts)
    :ok = R.close(db)
  end

  test "clear both indexes and roll back a failed batch", %{tmp_dir: path} do
    {:ok, db} = R.open(path)
    marker = {"s", "1", ""}
    add = {0, {:zadd, "z", [{1.0, "a"}], []}}
    :ok = R.commit(db, [add], marker)
    :ok = R.commit(db, [add, {0, {:del, ["z"]}}, {0, {:zadd, "z", [{2.0, "a"}], []}}], marker)
    assert {:error, :wrongtype} = R.commit(db, [add, {0, {:sadd, "z", ["b"]}}], {"s", "2", ""})
    assert {:ok, ^marker} = R.checkpoint(db)
    assert {:ok, [{"a", 2.0}]} = R.zrangebyscore(db, 0, "z", -5.0, 5.0, true)

    :ok =
      R.commit(
        db,
        [{0, {:zrem, "z", ["a"]}}, {0, {:lpush, "z", ["test"]}}, {0, {:rpop, "z"}}],
        marker
      )

    assert {:ok, []} = R.first(db, 0, 10)
    :ok = R.close(db)
  end

  test "multi-command reads use one snapshot", %{tmp_dir: path} do
    {:ok, db} = R.open(path)

    write = fn i ->
      value = <<i::32>>

      :ok =
        R.commit(db, [{0, {:set, "k", value}}, {0, {:hset, "h", "f", value}}], {"s", value, ""})
    end

    write.(0)
    writer = Task.async(fn -> Enum.each(1..500, write) end)

    for _ <- 1..500 do
      assert {:ok, [ok: value, ok: value]} = R.read_tx(db, 0, [{:get, "k"}, {:hget, "h", "f"}])
    end

    :ok = Task.await(writer)
    :ok = R.close(db)
  end
end
