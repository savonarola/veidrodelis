defmodule Vdr.Postgres.PgOutput do
  @moduledoc false
  alias Vdr.Postgres.Record

  defmodule Transaction do
    @moduledoc false
    defstruct [:lsn, :xid, rows: [], count: 0, bytes: 0]

    @type t :: %__MODULE__{
            lsn: non_neg_integer(),
            xid: non_neg_integer(),
            rows: [Record.t()],
            count: non_neg_integer(),
            bytes: non_neg_integer()
          }
  end

  @enforce_keys [:tables, :transaction_limit, :transaction_bytes]
  defstruct [:tables, :transaction_limit, :transaction_bytes, relations: %{}, tx: nil]

  @type t :: %__MODULE__{
          tables: %{{binary(), binary()} => [binary()]},
          relations: %{non_neg_integer() => {binary(), binary(), [{binary(), boolean()}]}},
          transaction_limit: pos_integer(),
          transaction_bytes: pos_integer(),
          tx: Transaction.t() | nil
        }

  @doc "Decode one pgoutput v1 message. Return ordered rows only at commit."
  @spec decode(binary(), t()) :: t() | {:commit, [Record.t()], non_neg_integer(), t()}
  def decode(<<?B, lsn::64, _time::64, xid::32>>, %__MODULE__{tx: nil} = state) do
    %{state | tx: %Transaction{lsn: lsn, xid: xid}}
  end

  def decode(<<?R, id::32, rest::binary>>, state) do
    [schema, rest] = :binary.split(rest, <<0>>)
    [table, <<_identity, count::16, fields::binary>>] = :binary.split(rest, <<0>>)
    cols = columns(fields, [])
    ^count = length(cols)
    expected = Map.fetch!(state.tables, {schema, table})
    ^expected = Enum.map(cols, &elem(&1, 0))
    %{state | relations: Map.put(state.relations, id, {schema, table, cols})}
  end

  def decode(<<?C, 0, lsn::64, end_lsn::64, _time::64>>, %{tx: %{lsn: lsn} = tx} = state) do
    {:commit, Enum.reverse(tx.rows), end_lsn, %{state | tx: nil}}
  end

  def decode(<<?T, count::32, flags, ids::binary>> = data, state)
      when byte_size(ids) == count * 4 do
    for <<id::32 <- ids>>, reduce: state do
      acc ->
        row = %Record{
          op: :truncate,
          cascade: Bitwise.band(flags, 1) != 0,
          restart_identity: Bitwise.band(flags, 2) != 0
        }

        add(acc, id, row, div(byte_size(data), count))
    end
  end

  def decode(<<op, id::32, rest::binary>> = data, state) when op in [?I, ?U, ?D] do
    {_, _, cols} = Map.fetch!(state.relations, id)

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
    add(state, id, %Record{op: kind[op], old: old, new: new}, byte_size(data))
  end

  def decode(<<tag, _::binary>>, state) when tag in [?Y, ?O], do: state

  defp add(%{tx: tx} = state, id, row, size) do
    if tx.count >= state.transaction_limit or tx.bytes + size > state.transaction_bytes,
      do: exit(:transaction_limit)

    {schema, table, _} = Map.fetch!(state.relations, id)
    row = %{row | schema: schema, table: table, xid: tx.xid, lsn: tx.lsn}
    %{state | tx: %{tx | rows: [row | tx.rows], count: tx.count + 1, bytes: tx.bytes + size}}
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
