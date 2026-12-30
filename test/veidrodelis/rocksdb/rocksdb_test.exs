defmodule Vdr.TS.RocksDBTest do
  use ExUnit.Case, async: true
  alias Vdr.TS.RocksDB, as: Store

  @moduletag :tmp_dir
  test "reopen exposes the working copy and matching progress", %{tmp_dir: path} do
    {:ok, db} = Store.open(path)
    assert :not_found = Store.checkpoint(db)
    key = <<0, 255>>
    marker = {"orders:v1", "12-0", <<2>>}
    ops = [{0, {:set, key, "old"}}, {1, {:set, key, "other"}}, {0, {:set, "", ""}}]
    assert :ok = Store.commit(db, ops, {"orders:v1", "11-0", <<1>>})
    assert :ok = Store.commit(db, [{0, {:del, [key, "missing"]}}], marker)
    :ok = Store.close(db)

    {:ok, db} = Store.open(path)
    assert {:ok, ^marker} = Store.checkpoint(db)
    assert {:ok, nil} = Store.get(db, 0, key)
    assert {:ok, "other"} = Store.get(db, 1, key)
    assert {:ok, ""} = Store.get(db, 0, "")
    :ok = Store.close(db)
  end

  test "reject a batch without changing the prior checkpoint or values", %{tmp_dir: path} do
    {:ok, db} = Store.open(path)
    marker = {"a", "1", ""}
    assert :ok = Store.commit(db, [], marker)

    assert_raise ArgumentError, fn ->
      Store.commit(db, [{0, {:set, "k", "partial"}}, {0, {:unsupported}}], {"a", "2", ""})
    end

    assert {:ok, nil} = Store.get(db, 0, "k")
    assert {:ok, ^marker} = Store.checkpoint(db)
    :ok = Store.close(db)
  end
end
