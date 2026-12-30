defmodule Vdr.TS.RocksDB.TimingTest do
  use ExUnit.Case
  alias Vdr.TS.RocksDB, as: Store

  @tag :timing
  @tag :tmp_dir
  test "time synchronous batches, point reads and reopen", %{tmp_dir: path} do
    {:ok, db} = Store.open(path)
    keys = Enum.map(1..10_000, &Integer.to_string/1)
    value = :binary.copy("a", 64)
    batches = Enum.chunk_every(keys, 100)

    {writes, :ok} =
      :timer.tc(fn ->
        Enum.each(batches, fn batch ->
          ops = Enum.map(batch, &{0, {:set, &1, value}})
          :ok = Store.commit(db, ops, {"sample", List.last(batch), ""}, sync: true)
        end)
      end)

    {reads, :ok} =
      :timer.tc(fn ->
        Enum.each(keys, fn key -> {:ok, ^value} = Store.get(db, 0, key) end)
      end)

    :ok = Store.close(db)

    {reopen, db} =
      :timer.tc(fn ->
        {:ok, db} = Store.open(path)
        {:ok, {"sample", "10000", ""}} = Store.checkpoint(db)
        {:ok, ^value} = Store.get(db, 0, "10000")
        db
      end)

    :ok = Store.close(db)

    IO.inspect(%{
      sync_batch_us: writes / length(batches),
      get_us: reads / length(keys),
      reopen_us: reopen
    })
  end
end
