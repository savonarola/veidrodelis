defmodule Vdr.Postgres.PgOutput do
  @moduledoc false
  alias Vdr.Postgres.Record

  # pgoutput protocol version 1 sends complete transactions in commit order.
  def decode(<<?B, lsn::64, _time::64, xid::32>>, %{tx: nil} = s) do
    %{s | tx: %{lsn: lsn, xid: xid, rows: [], count: 0, bytes: 0}}
  end

  def decode(<<?R, id::32, rest::binary>>, s) do
    [schema, rest] = :binary.split(rest, <<0>>)
    [table, <<_identity, count::16, fields::binary>>] = :binary.split(rest, <<0>>)
    cols = columns(fields, [])
    ^count = length(cols)
    expected = Map.fetch!(s.tables, {schema, table})
    ^expected = Enum.map(cols, &elem(&1, 0))
    %{s | relations: Map.put(s.relations, id, {schema, table, cols})}
  end

  def decode(<<?C, 0, lsn::64, end_lsn::64, _time::64>>, %{tx: %{lsn: lsn} = tx} = s) do
    {:commit, Enum.reverse(tx.rows), end_lsn, %{s | tx: nil}}
  end

  def decode(<<?T, count::32, flags, ids::binary>> = data, s) when byte_size(ids) == count * 4 do
    for <<id::32 <- ids>>, reduce: s do
      acc ->
        row = %Record{
          op: :truncate,
          cascade: Bitwise.band(flags, 1) != 0,
          restart_identity: Bitwise.band(flags, 2) != 0
        }

        add(acc, id, row, div(byte_size(data), count))
    end
  end

  def decode(<<op, id::32, rest::binary>> = data, s) when op in [?I, ?U, ?D] do
    {_, _, cols} = Map.fetch!(s.relations, id)

    {old, rest} =
      case rest do
        <<kind, bytes::binary>> when kind in [?K, ?O] -> tuple(bytes, cols, kind == ?K)
        _ -> {nil, rest}
      end

    {new, <<>>} =
      case rest do
        <<?N, bytes::binary>> -> tuple(bytes, cols, false)
        <<>> when op == ?D -> {nil, <<>>}
      end

    kind = %{?I => :insert, ?U => :update, ?D => :delete}
    add(s, id, %Record{op: kind[op], old: old, new: new}, byte_size(data))
  end

  def decode(<<tag, _::binary>>, s) when tag in [?Y, ?O], do: s

  defp add(%{tx: tx} = s, id, row, size) do
    if tx.count >= s.opts[:transaction_limit] or tx.bytes + size > s.opts[:transaction_bytes],
      do: exit(:transaction_limit)

    {schema, table, _} = Map.fetch!(s.relations, id)
    row = %{row | schema: schema, table: table, xid: tx.xid, lsn: tx.lsn}
    %{s | tx: %{tx | rows: [row | tx.rows], count: tx.count + 1, bytes: tx.bytes + size}}
  end

  defp columns(<<>>, acc), do: Enum.reverse(acc)

  defp columns(<<flags, rest::binary>>, acc) do
    [name, <<_oid::32, _modifier::32, rest::binary>>] = :binary.split(rest, <<0>>)
    columns(rest, [{name, Bitwise.band(flags, 1) == 1} | acc])
  end

  defp tuple(<<count::16, data::binary>>, cols, keys_only) when length(cols) == count do
    Enum.reduce(cols, {%{}, data}, fn {name, key}, {row, bytes} ->
      {value, rest} =
        case bytes do
          <<?n, rest::binary>> -> {nil, rest}
          <<?u, rest::binary>> -> {:unchanged, rest}
          <<?t, len::32, value::binary-size(len), rest::binary>> -> {value, rest}
        end

      if keys_only and not key, do: {row, rest}, else: {Map.put(row, name, value), rest}
    end)
  end
end
