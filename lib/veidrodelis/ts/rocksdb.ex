defmodule Vdr.TS.RocksDB do
  @moduledoc false
  alias Vdr.TS
  @type op :: {non_neg_integer(), tuple()}
  @type checkpoint :: {binary(), binary(), binary()}

  @spec open(Path.t(), keyword()) :: {:ok, reference()} | {:error, term()}
  def open(path, opts \\ []) do
    opts = Keyword.validate!(opts, direct_io: false, cache_mb: 32, jobs: 2, buffer_mb: 64)

    unless opts[:cache_mb] in 1..8192 and opts[:buffer_mb] in 1..1024 and opts[:jobs] in 1..32,
      do: raise(ArgumentError, "invalid RocksDB resource limits")

    TS.rocks_open(path, opts[:direct_io], opts[:cache_mb], opts[:jobs], opts[:buffer_mb])
  end

  def flush(db), do: TS.rocks_flush(db)
  def sync_wal(db), do: TS.rocks_sync_wal(db)
  def close(db), do: TS.rocks_close(db)
  def get(db, number, key), do: TS.rocks_get(db, number, key)
  def hmget(db, number, key, fields), do: TS.rocks_hmget(db, number, key, fields)

  @doc "Read several commands from a single snapshot. Return each command result in input order."
  def read_tx(db, number, commands), do: TS.rocks_read_tx(db, number, commands)

  for {name, arity} <- [
        sismember: 2,
        sfirst: 2,
        snext: 3,
        zscore: 2,
        zrangebyscore: 4,
        lrange: 3,
        zcard: 1,
        zrank: 2,
        zrevrank: 2,
        zcount: 3,
        zrange: 4
      ] do
    args = Macro.generate_arguments(arity, __MODULE__)

    def unquote(name)(db, number, unquote_splicing(args)) do
      with {:ok, [result]} <- read_tx(db, number, [{unquote(name), unquote_splicing(args)}]),
           do: result
    end
  end

  @doc "Read one field."
  def hget(db, number, key, field) do
    with {:ok, [value]} <- hmget(db, number, key, [field]), do: {:ok, value}
  end

  @doc "Return the first matching keys in binary order."
  def first(db, number, count, opts \\ []),
    do: TS.rocks_scan(db, number, nil, nil, count, prefix(opts))

  @doc "Continue strictly after a key."
  def next(db, number, key, count, opts \\ []),
    do: TS.rocks_scan(db, number, nil, key, count, prefix(opts))

  @doc "Return ordered field and value pairs."
  def hfirst(db, number, key, count, opts \\ []) when is_binary(key),
    do: TS.rocks_scan(db, number, key, nil, count, prefix(opts))

  @doc "Continue strictly after a field."
  def hnext(db, number, key, field, count, opts \\ []) when is_binary(key),
    do: TS.rocks_scan(db, number, key, field, count, prefix(opts))

  defp prefix(opts) do
    [prefix: prefix] = Keyword.validate!(opts, prefix: "")
    prefix
  end

  @doc "Write a WAL-backed batch. Set sync: true to wait for stable storage."
  @spec commit(reference(), [op()], checkpoint(), keyword()) :: :ok | {:error, term()}
  def commit(db, ops, {source, cursor, state}, opts \\ [])
      when is_binary(source) and is_binary(cursor) and is_binary(state) do
    [sync: sync] = Keyword.validate!(opts, sync: false)
    TS.rocks_commit(db, ops, :erlang.term_to_binary({2, source, cursor, state}), sync)
  end

  @doc "Read the last committed checkpoint before starting a writer."
  @spec checkpoint(reference()) :: {:ok, checkpoint()} | :not_found | {:error, term()}
  def checkpoint(db) do
    with {:ok, bytes} <- TS.rocks_checkpoint(db) do
      case :erlang.binary_to_term(bytes, [:safe]) do
        {2, source, cursor, state}
        when is_binary(source) and is_binary(cursor) and is_binary(state) ->
          {:ok, {source, cursor, state}}

        _ ->
          {:error, :invalid_checkpoint}
      end
    end
  rescue
    ArgumentError -> {:error, :invalid_checkpoint}
  end
end
