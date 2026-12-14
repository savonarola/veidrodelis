defmodule Vdr.Tuple do
  @moduledoc """
  Packs tuples of binaries and nested tuples into lexicographically ordered binaries.

  Use `pack/1` before writing a tuple and `unpack/1` after reading it.
  Ordinary Redis operations treat the packed bytes as a binary. For scans,
  set `encoding: :tuple` to pass tuple filters and receive decoded tuples.
  Hash scans take separate field and value encodings, such as `{:tuple, :binary}`.

  ## Binary format

  All byte values below are hexadecimal. The top-level tuple is a sequence
  of encoded elements. It has no header, element count or terminator.
  The end of the input ends the top-level tuple.

      tuple   = element*
      element = binary | nested
      binary  = 01 (nonzero | 00 FF)* 00 00
      nonzero = 01..FF
      nested  = 05 element* 00

  `*` means zero or more repetitions. Encode elements from left to right:

  * **Binary:** Write `01`. Copy each nonzero byte unchanged and replace each
    zero byte with `00 FF`. Write `00 00` to end the binary. The payload can
    contain any bytes. No character encoding or normalization applies.
  * **Nested tuple:** Write `05`, encode its elements recursively, then write
    a single `00` to close it. Only interpret `00` as a tuple terminator
    when reading the next element tag inside a nested tuple.

  | Elixir tuple | Packed bytes (hex) |
  | --- | --- |
  | `{}` | Empty binary |
  | `{""}` | `01 00 00` |
  | `{{}}` | `05 00` |
  | `{"a", "b"}` | `01 61 00 00 01 62 00 00` |
  | `{<<0, 255>>}` | `01 00 FF FF 00 00` |
  | `{"a", {"b"}}` | `01 61 00 00 05 01 62 00 00 00` |

  Lua's `ts.pack` and `ts.unpack` use this format with arrays of strings
  and nested arrays. External clients must use the same byte rules.
  FoundationDB's tuple layer uses a different binary terminator (`00`
  instead of `00 00`). The formats are not interchangeable.

  ## Ordering

  Compare packed binaries byte by byte as unsigned bytes. This compares
  tuple elements from left to right, recursively. The first unequal element
  decides the order. A binary sorts before a nested tuple because `01 < 05`.
  When one tuple contains all the leading elements of another, the shorter
  tuple sorts first. This differs from Elixir's native tuple comparison,
  which compares tuple sizes first.

  Binaries retain their byte order. At the first difference, an escaped
  zero (`00 FF`) sorts before any nonzero byte. The binary terminator
  (`00 00`) sorts before even an escaped zero, so a binary sorts before
  every longer binary that starts with the same bytes.

      iex> Vdr.Tuple.pack({"a"}) < Vdr.Tuple.pack({"a", "b"})
      true
      iex> Vdr.Tuple.pack({"a"}) < Vdr.Tuple.pack({<<97, 0>>})
      true
      iex> Vdr.Tuple.pack({"a", "z"}) < Vdr.Tuple.pack({"b"})
      true

  ## Tuple prefixes and structural matches

  An explicit tuple prefix selects complete leading elements. For example,
  `prefix: {"a"}` includes `{"a"}` and `{"a", "b"}` but excludes `{"ab"}`.
  A nested tuple in a prefix must also be complete.

  A structural match can use a longer index prefix than an explicit tuple
  prefix. For example, consider this set member pattern:

      match: {{"a", "b"}, {"c", :"$1"}}

  The matcher can seek through `"c"` because every byte before the binding
  is known. The index prefix ends **inside** the second nested tuple:

      05 01 61 00 00 01 62 00 00 00   05 01 63 00 00

  In contrast, `prefix: {{"a", "b"}, {"c"}}` appends a closing `00` after
  `"c"`. It excludes `{{"a", "b"}, {"c", "d"}}`, which the pattern matches
  with `"d"` bound to `:"$1"`.
  """

  @doc """
  Encodes a tuple as a lexicographically ordered binary.

  Raises `ArgumentError` if an element is neither a binary nor a tuple.

      iex> Vdr.Tuple.pack({"a", {""}})
      <<1, 97, 0, 0, 5, 1, 0, 0, 0>>

      iex> Base.encode16(Vdr.Tuple.pack({<<0, 255>>}))
      "0100FFFF0000"
  """
  @spec pack(tuple()) :: binary()
  def pack(tuple), do: IO.iodata_to_binary(elements(tuple))

  defp elements(tuple), do: Enum.map(Tuple.to_list(tuple), &encode/1)
  defp encode(t) when is_tuple(t), do: [5, elements(t), 0]

  defp encode(b) when is_binary(b),
    do: [1, :binary.replace(b, <<0>>, <<0, 255>>, [:global]), 0, 0]

  defp encode(_), do: raise(ArgumentError, "expected a binary or nested tuple")

  @doc """
  Decodes the entire binary as one tuple.

  Raises `ArgumentError` for an unknown element tag, an invalid zero escape,
  an unterminated binary or nested tuple, or a stray top-level terminator.

      iex> Vdr.Tuple.unpack(<<>>)
      {}
      iex> Vdr.Tuple.unpack(<<5, 1, 0, 255, 0, 0, 0>>)
      {{<<0>>}}
      iex> Vdr.Tuple.unpack(<<1, 0, 42>>)
      ** (ArgumentError) invalid packed tuple
  """
  @spec unpack(binary()) :: tuple()
  def unpack(bytes), do: decode(bytes, [], [])

  defp decode("", acc, []), do: finish(acc)

  defp decode(<<0, rest::binary>>, acc, [parent | stack]),
    do: decode(rest, [finish(acc) | parent], stack)

  defp decode(<<5, rest::binary>>, acc, stack), do: decode(rest, [], [acc | stack])
  defp decode(<<1, rest::binary>>, acc, stack), do: field(rest, [], acc, stack)
  defp decode(_, _, _), do: invalid()
  defp finish(acc), do: acc |> Enum.reverse() |> List.to_tuple()

  defp field(bytes, parts, acc, stack) do
    case :binary.split(bytes, <<0>>) do
      [part, <<0, rest::binary>>] ->
        value = if parts == [], do: part, else: IO.iodata_to_binary([parts, part])
        decode(rest, [value | acc], stack)

      [part, <<255, rest::binary>>] ->
        field(rest, [parts, part, 0], acc, stack)

      _ ->
        invalid()
    end
  end

  defp invalid, do: raise(ArgumentError, "invalid packed tuple")

  @doc """
  Returns binary bounds for a tuple and all its top-level extensions.

  The inclusive lower bound is the packed prefix. Every nonempty packed
  tuple ends in `00`. Replace that last byte with `01` to obtain the
  exclusive upper bound. This bound is a comparison key and need not be
  a valid packed tuple. The empty tuple matches every tuple.

      iex> Vdr.Tuple.range({"a"})
      [min: {:included, <<1, 97, 0, 0>>}, max: {:excluded, <<1, 97, 0, 1>>}]

      iex> Vdr.Tuple.range({})
      [min: :unbounded, max: :unbounded]
  """
  @spec range(tuple()) :: keyword()
  def range(prefix) do
    case pack(prefix) do
      "" ->
        [min: :unbounded, max: :unbounded]

      lower ->
        stem = binary_part(lower, 0, byte_size(lower) - 1)
        [min: {:included, lower}, max: {:excluded, stem <> <<1>>}]
    end
  end
end
