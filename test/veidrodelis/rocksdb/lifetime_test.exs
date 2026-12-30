defmodule Vdr.TS.RocksDB.LifetimeTest do
  use ExUnit.Case
  alias Veidrodelis, as: V

  @moduletag :tmp_dir

  test "the writer releases the directory while the creator is still alive", %{tmp_dir: path} do
    monitor = open_and_drop(path)
    :erlang.garbage_collect()
    assert_receive {:DOWN, ^monitor, :process, _, :normal}, 5000
    assert {:ok, _} = V.standalone_storage(storage: {:rocksdb, path: path})
  end

  defp open_and_drop(path) do
    {:ok, {Vdr.Store, {:rocksdb, writer, _}}} =
      V.standalone_storage(storage: {:rocksdb, path: path})

    Process.monitor(writer)
  end

  test "a shared store survives creator exit and closes after the last holder exits", %{
    tmp_dir: path
  } do
    for storage <- [:memory, {:rocksdb, path: path}] do
      parent = self()

      holder =
        Task.async(fn ->
          recipient = self()
          interval = if storage == :memory, do: 1, else: 30_000

          {creator, ref} =
            spawn_monitor(fn ->
              {:ok, store} = V.standalone_storage(storage: storage, commit_interval: interval)
              {:ok, true} = V.set(store, 0, "counter", "1")
              send(recipient, {:store, store})
            end)

          assert_receive {:store, store}, 5000
          assert_receive {:DOWN, ^ref, :process, ^creator, :normal}, 5000
          assert {:ok, "1"} = V.get(store, 0, "counter")
          assert {:ok, {writer, _, _} = first} = V.write_async(store, 0, {:incr, "counter"})
          assert :ok = V.await(first)
          assert {:ok, 2} = V.result(first)
          send(parent, {:writer, writer})

          receive do
            :release ->
              {:ok, ticket} = V.write_async(store, 0, {:incr, "counter"})
              ticket
          end
        end)

      assert_receive {:writer, writer}, 5000
      ref = Process.monitor(writer)
      send(holder.pid, :release)
      ticket = Task.await(holder)
      assert_receive {:DOWN, ^ref, :process, ^writer, :normal}, 5000
      assert {:ok, 3} = V.result(ticket)
    end

    {:ok, reopened} = V.standalone_storage(storage: {:rocksdb, path: path})
    assert {:ok, "3"} = V.get(reopened, 0, "counter")
  end
end
