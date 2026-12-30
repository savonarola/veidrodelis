defmodule Vdr.TS.RocksDB.RestartTest do
  use ExUnit.Case
  use CommandMatchers
  alias Veidrodelis, as: V
  @moduletag :tmp_dir

  test "a locked directory returns an error and explicit close allows immediate reopen", %{
    tmp_dir: path
  } do
    opts = [storage: {:rocksdb, path: path}, commit_interval: 30_000]
    assert {:ok, store} = V.standalone_storage(opts)
    assert {:error, _} = V.standalone_storage(opts)
    assert {:ok, ticket} = V.write_async(store, 0, {:incr, "n"})
    assert :ok = V.close(store)
    assert {:ok, 1} = V.result(ticket)
    assert {:ok, other} = V.standalone_storage(opts)
    assert {:ok, "1"} = V.get(other, 0, "n")
    assert :ok = V.close(other)
  end

  test "a killed projection releases the directory even with a retained registry entry", %{
    tmp_dir: path
  } do
    id = "restart-" <> Base.encode16(:crypto.strong_rand_bytes(8))
    client = [host: "127.0.0.1", port: 26378]
    {:ok, redis} = Redix.start_link(client)

    on_exit(fn ->
      {:ok, cleanup} = Redix.start_link(client)
      Redix.command!(cleanup, ["DEL", id])
      Redix.stop(cleanup)
    end)

    opts = [id: id, backend: {:redis, client}, storage: {:rocksdb, path: path}]
    pid = start_supervised!({V, opts})

    assert_within 5000 do
      assert V.ready?(id)
    end

    assert {:ok, old} = Vdr.Registry.lookup(id)
    assert {:ok, handle} = V.handle(id)
    assert 2 == Redix.command!(redis, ["ZADD", id, "+inf", "high", "-inf", "low"])

    assert_within 5000 do
      assert {:ok, :pos_inf} = V.zscore(handle, 0, id, "high")
    end

    Process.exit(pid, :kill)

    assert_within 5000 do
      assert {:ok, %{pid: new}} = Vdr.Registry.lookup(id)
      assert new != pid
      assert {:ok, :neg_inf} = V.zscore(handle, 0, id, "low")
    end

    assert {:error, :closed} = Vdr.TS.get(old.handle_state.ts_storage, 0, id)
  end

  test "invalid database numbers only fail their own tickets", %{tmp_dir: path} do
    {:ok, store} = V.standalone_storage(storage: {:rocksdb, path: path}, commit_interval: 5000)
    {:ok, first} = V.write_async(store, 0, {:incr, "n"})
    {:ok, bad} = V.write_async(store, -1, {:incr, "n"})
    {:ok, last} = V.write_async(store, 0, {:incr, "n"})
    assert :ok = V.await(last)
    assert {:ok, 1} = V.result(first)
    assert {:error, _} = V.result(bad)
    assert {:ok, 2} = V.result(last)
  end
end
