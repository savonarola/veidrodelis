defmodule Vdr.TS.RocksDB.NativeTest do
  use ExUnit.Case, async: true
  alias Vdr.TS.RocksDB, as: R
  @moduletag :tmp_dir

  test "renamed generations and their checkpoint roll back or survive reopen together", %{
    tmp_dir: path
  } do
    {:ok, db} = R.open(path)
    first = {"s", "1", ""}
    last = {"s", "2", ""}

    assert :ok =
             R.commit(db, [{0, {:hset, "a", "f", "new"}}, {1, {:hset, "b", "f", "old"}}], first)

    ops = [{0, {:rename, "a", "b"}}, {0, {:move_key, "b", 1}}]
    assert {:error, :wrongtype} = R.commit(db, ops ++ [{1, {:sadd, "b", ["x"]}}], last)
    assert {:ok, ^first} = R.checkpoint(db)
    assert {:ok, "new"} = R.hget(db, 0, "a", "f")
    assert {:ok, "old"} = R.hget(db, 1, "b", "f")
    assert :ok = R.commit(db, ops, last)
    :ok = R.close(db)
    {:ok, db} = R.open(path)
    assert {:ok, ^last} = R.checkpoint(db)
    assert {:ok, nil} = R.hget(db, 0, "a", "f")
    assert {:ok, nil} = R.hget(db, 0, "b", "f")
    assert {:ok, "new"} = R.hget(db, 1, "b", "f")
    :ok = R.close(db)
  end

  test "a failed transaction rolls back field deletion and the checkpoint", %{tmp_dir: path} do
    {:ok, db} = R.open(path)
    marker = {"s", "1", "state"}
    assert :ok = R.commit(db, [{0, {:hset, "h", "a", "one"}}, {0, {:set, "k", "string"}}], marker)

    assert {:error, :wrongtype} =
             R.commit(db, [{0, {:hdel, "h", ["a"]}}, {0, {:hdel, "k", ["a"]}}], {"s", "2", "new"})

    :ok = R.close(db)
    {:ok, db} = R.open(path)
    assert {:ok, ^marker} = R.checkpoint(db)
    assert {:ok, "one"} = R.hget(db, 0, "h", "a")
    :ok = R.close(db)
  end

  test "a closed resource rejects new operations and releases its directory", %{tmp_dir: path} do
    {:ok, db} = R.open(path)
    assert :ok = R.close(db)
    assert {:error, :closed} = R.get(db, 0, "k")
    assert {:error, :closed} = R.hfirst(db, 0, "h", 1)
    assert {:error, :closed} = R.hmget(db, 0, "h", ["a"])
    assert {:error, :closed} = R.commit(db, [], {"s", "1", ""})
    assert {:error, :closed} = R.checkpoint(db)
    {:ok, reopened} = R.open(path)
    assert :ok = R.close(reopened)
  end

  test "field batches and scan pages each see a single commit", %{tmp_dir: path} do
    {:ok, db} = R.open(path)
    fields = for i <- 1..64, do: <<i>>

    write = fn n ->
      ops = for field <- fields, do: {0, {:hset, "h", field, <<n::32>>}}
      :ok = R.commit(db, ops, {"s", <<n::32>>, ""})
    end

    write.(0)
    writer = Task.async(fn -> Enum.each(1..200, write) end)

    for _ <- 1..200 do
      assert {:ok, [value | _] = values} = R.hmget(db, 0, "h", fields)
      assert values == List.duplicate(value, 64)
      assert {:ok, [{_, version} | _] = pairs} = R.hfirst(db, 0, "h", 64)
      assert pairs == Enum.map(fields, &{&1, version})
    end

    assert :ok = Task.await(writer)
    assert {:ok, {"s", <<200::32>>, ""}} = R.checkpoint(db)
    assert :ok = R.close(db)
  end
end
