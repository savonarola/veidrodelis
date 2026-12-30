defmodule Vdr.TS.RocksDB.Storage do
  @moduledoc "Storage selection and publication for the stream recovery test fixture."
  alias Vdr.TS.RocksDB, as: R
  alias Vdr.TS

  def open(:memory), do: {:ok, {TS, TS.create(), :memory}}

  def open({:rocksdb, opts}) do
    {path, options} = Keyword.pop!(opts, :path)
    {wal, options} = Keyword.pop(options, :wal, :async)

    unless wal in [:async, :sync] or
             match?({:interval, ms} when is_integer(ms) and ms in 1..86_400_000, wal),
           do: raise(ArgumentError, "invalid WAL policy")

    with {:ok, db} <- R.open(path, options), do: {:ok, {R, db, wal}}
  end

  def checkpoint({TS, _, _}), do: :not_found
  def checkpoint({R, db, _}), do: R.checkpoint(db)

  def schedule_sync({R, _, {:interval, ms}}), do: Process.send_after(self(), :sync_wal, ms)
  def schedule_sync(_), do: :ok
  def sync({R, db, _}), do: R.sync_wal(db)
  def sync({TS, _, _}), do: :ok

  def commit({TS, db, _}, ops, _) do
    if Enum.all?(TS.tx(db, ops, true), &match?({:ok, _}, &1)),
      do: :ok,
      else: {:error, :write_failed}
  end

  def commit({R, db, wal}, ops, checkpoint),
    do: R.commit(db, ops, checkpoint.(), sync: wal == :sync)

  def reset({TS, db, _}, _) do
    :ok = TS.destroy(db)
    open(:memory)
  end

  def reset({R, db, _} = store, checkpoint) do
    {source, id, bytes} = checkpoint.()

    with :ok <- Vdr.TS.rocks_reset(db, :erlang.term_to_binary({2, source, id, bytes})),
         do: {:ok, store}
  end

  def close({TS, db, _}), do: TS.destroy(db)
  def close({R, db, _}), do: R.close(db)

  def publish(table, store), do: :ets.insert(table, {:reader, make_ref(), store})
  def invalidate(table), do: :ets.delete(table, :reader)

  @doc "Check publication again after the native read to reject races with an in-place rebuild."
  def read_tx(table, number, commands) do
    case published(table) do
      [{:reader, _, {module, db, _}}] = before ->
        result = module.read_tx(db, number, commands)
        if published(table) == before, do: result, else: {:error, :not_ready}

      [] ->
        {:error, :not_ready}
    end
  end

  defp published(table) do
    :ets.lookup(table, :reader)
  rescue
    ArgumentError -> []
  end
end
