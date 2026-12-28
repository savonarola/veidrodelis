defmodule Vdr.Projection.StorageTest do
  use ExUnit.Case, async: true
  alias Vdr.Projection.Storage

  test "destroy clears both the published store and the replacement" do
    {:ok, storage} = Storage.init(make_ref(), :postgres)
    {:ok, storage} = Storage.begin_rebuild(storage)
    {:ok, storage} = Storage.project(storage, [{0, {:set, "k", "old"}}])
    {:ok, storage} = Storage.declare_ready(storage)
    {:ok, storage} = Storage.begin_rebuild(storage)
    {:ok, storage} = Storage.project(storage, [{0, {:set, "k", "new"}}])
    assert {:ok, "old"} = Veidrodelis.get(storage.id, 0, "k")
    assert {:ok, [ok: "new"]} = Vdr.TS.read_tx(storage.new_ts_storage, 0, [{:get, "k"}])
    assert :ok = Storage.destroy(storage)

    for store <- [storage.ts_storage, storage.new_ts_storage] do
      assert {:ok, [ok: nil]} = Vdr.TS.read_tx(store, 0, [{:get, "k"}])
    end
  end

  for buffered <- [false, true] do
    test "failed batches suppress earlier watch notifications with buffered=#{buffered}" do
      {:ok, storage} = Storage.init(make_ref(), :kafka, [], unquote(buffered))
      {:ok, storage} = Storage.begin_rebuild(storage)
      {:ok, storage} = Storage.declare_ready(storage)
      ref = make_ref()
      {:reply, :ok, storage} = Storage.handle_call(storage, {:watch, self(), 0, "k", ref})
      ops = [{0, {:set, "k", "string"}}, {0, {:lpush, "k", ["invalid"]}}]
      result = with {:ok, staged} <- Storage.project(storage, ops), do: Storage.commit(staged)
      assert {:error, :write_failed} = result
      refute_received {^ref, _}
    end
  end
end
