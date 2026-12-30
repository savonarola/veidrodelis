defmodule Vdr.TS.RocksDB.HashScanTest do
  use ExUnit.Case, async: true
  alias Vdr.TS.RocksDB, as: R
  @moduletag :tmp_dir
  @marker {"src", "1", ""}

  test "HMGET preserves duplicates, binary values, missing fields and database boundaries", %{
    tmp_dir: path
  } do
    {:ok, db} = R.open(path)

    ops = [
      {0, {:hset, "h", "", <<255>>}},
      {0, {:hset, "h", "x", ""}},
      {1, {:hset, "h", "x", "other"}},
      {0, {:hset, "hx", "", "adjacent"}}
    ]

    assert :ok = R.commit(db, ops, @marker)
    :ok = R.close(db)
    {:ok, db} = R.open(path)
    assert {:ok, ["", nil, <<255>>, ""]} = R.hmget(db, 0, "h", ["x", "?", "", "x"])
    assert {:ok, []} = R.hmget(db, 0, "h", [])
    assert {:ok, [nil]} = R.hmget(db, 0, "missing", ["x"])
    assert {:ok, "other"} = R.hget(db, 1, "h", "x")
    assert {:ok, @marker} = R.checkpoint(db)
    :ok = R.close(db)
  end

  test "ordered scans cross binary boundaries and stay within the requested prefix", %{
    tmp_dir: path
  } do
    {:ok, db} = R.open(path)
    keys = ["", "a", "a\0", "ab", <<255>>, <<255, 255>>]
    ops = for k <- keys, do: {0, {:set, k, "v"}}
    fields = for k <- keys, do: {0, {:hset, "h", k, k}}
    assert :ok = R.commit(db, ops ++ fields ++ [{1, {:set, "extra", "db"}}], @marker)
    assert {:ok, ["", "a"]} = R.first(db, 0, 2)
    assert {:ok, ["a\0", "ab", "h", <<255>>, <<255, 255>>]} = R.next(db, 0, "a", 9)
    assert {:ok, ["a\0", "ab"]} = R.next(db, 0, "a", 4, prefix: "a")
    assert {:ok, []} = R.first(db, 0, 0)
    assert {:ok, [{"", ""}, {"a", "a"}]} = R.hfirst(db, 0, "h", 2)
    assert {:ok, [{"a\0", "a\0"}, {"ab", "ab"}]} = R.hnext(db, 0, "h", "a", 9, prefix: "a")
    assert {:ok, [{<<255, 255>>, <<255, 255>>}]} = R.hnext(db, 0, "h", <<255>>, 9)
    assert {:ok, []} = R.hfirst(db, 1, "h", 10)
    :ok = R.close(db)
  end

  test "replacing or deleting a hash clears only its fields and rejects conflicting types", %{
    tmp_dir: path
  } do
    {:ok, db} = R.open(path)

    assert :ok =
             R.commit(db, [{0, {:hset, "h", "a", "1"}}, {0, {:hset, "h\0", "a", "2"}}], @marker)

    assert {:error, :wrongtype} = R.get(db, 0, "h")

    assert {:error, :wrongtype} =
             R.commit(db, [{0, {:set, "h", ""}}, {0, {:hset, "h", "x", "y"}}], {"src", "2", ""})

    assert {:ok, @marker} = R.checkpoint(db)
    assert {:ok, "1"} = R.hget(db, 0, "h", "a")
    assert :ok = R.commit(db, [{0, {:set, "h", ""}}], @marker)
    assert {:error, :wrongtype} = R.hget(db, 0, "h", "a")

    assert :ok =
             R.commit(
               db,
               [
                 {0, {:del, ["h"]}},
                 {0, {:hset, "h", "x", "1"}},
                 {0, {:del, ["h"]}},
                 {0, {:hset, "h", "y", "2"}}
               ],
               @marker
             )

    assert {:ok, [{"y", "2"}]} = R.hfirst(db, 0, "h", 10)
    assert {:ok, "2"} = R.hget(db, 0, "h\0", "a")
    :ok = R.close(db)
  end
end
