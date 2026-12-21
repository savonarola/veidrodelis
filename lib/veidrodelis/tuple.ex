defmodule Vdr.Tuple do
  @moduledoc """
  Packs FoundationDB tuples into lexicographically ordered binaries.

  Use `pack/1` before writing a tuple and `unpack/1` after reading it.
  Ordinary Redis operations treat the packed bytes as a binary. For scans,
  set `encoding: :tuple` to pass tuple filters and receive decoded tuples.
  Hash scans take separate field and value encodings, such as `{:tuple, :binary}`.

  ## Element types

  Pass a tuple to `pack/1` or a dense array to Lua's `ts.pack`. The same
  element representations apply to decoded results, scan bounds and patterns.
  Each tag denotes a single element. A binding captures the entire tagged value.

  | Type | Elixir | Lua | Code (hex) |
  | --- | --- | --- | --- |
  | Null | `nil` | `ts.null` | `00` |
  | Byte string | `"x"` | `"x"` | `01` |
  | Unicode string | `{:utf8, "λ"}` | `{utf8 = "λ"}` | `02` |
  | Nested tuple | `{1, true}` | `{1, true}` | `05` |
  | Integer | `-42` | `-42` | `0B` to `1D` |
  | Single precision | `{:f32, 1.5}` | `{f32 = 1.5}` | `20` |
  | Double precision | `{:f64, 1.5}` | `{f64 = 1.5}` | `21` |
  | Boolean | `false`, `true` | `false`, `true` | `26`, `27` |
  | UUID | `{:uuid, bytes}` | `{uuid = bytes}` | `30` |
  | Versionstamp | `{:versionstamp, bytes}` | `{versionstamp = bytes}` | `33` |

  Unicode strings must contain valid UTF-8. UUIDs require 16 raw bytes.
  Versionstamps require 12 raw bytes: 10 transaction bytes and 2 user bytes.
  The codec stores the bytes as supplied. It does not fill in a commit version.

  Integer magnitudes may occupy up to 255 bytes. LuaJIT stores numbers as
  doubles. Bare whole numbers from `-(2^53 - 1)` through `2^53 - 1` encode
  as integers. For larger magnitudes use canonical decimal strings such as
  `{integer = "18446744073709551616"}`. Lua returns these integers in that form.

  Tag floats even when they have a fractional part. Single precision rounds
  to the nearest representable value. Finite values that overflow raise an
  error. Elixir uses `:neg_inf`, `:pos_inf` and `:nan` inside float tags for
  special IEEE values. Lua uses its native floating-point values.

  Use `ts.null` in Lua arrays because assigning `nil` removes the entry.
  Lua tags are single-key tables. An array such as `{"utf8", "x"}` always
  denotes a nested tuple. Invalid inputs raise `badarg`.

      iex> row = {nil, 42, true, {:utf8, "λ"}, {{:f32, 1.5}}}
      iex> Vdr.Tuple.unpack(Vdr.Tuple.pack(row))
      {nil, 42, true, {:utf8, "λ"}, {{:f32, 1.5}}}

  ## Binary format

  All byte values below are hexadecimal. The top-level tuple is a sequence
  of encoded elements. It has no header, element count or terminator.
  The end of the input ends the top-level tuple.

  * **Binary:** Write `01`. Copy each nonzero byte unchanged and replace each
    zero byte with `00 FF`. Write `00` to end the binary. The payload can
    contain any bytes. No character encoding or normalization applies.
  * **Nested tuple:** Write `05`, encode its elements recursively, then write
    a single `00` to close it. Inside a nested tuple, encode null as `00 FF`.
    At the top level, encode null as `00`.

  | Elixir tuple | Packed bytes (hex) |
  | --- | --- |
  | `{}` | Empty binary |
  | `{""}` | `01 00` |
  | `{{}}` | `05 00` |
  | `{"a", "b"}` | `01 61 00 01 62 00` |
  | `{<<0, 255>>}` | `01 00 FF FF 00` |
  | `{"a", {"b"}}` | `01 61 00 05 01 62 00 00` |

  See the [FoundationDB tuple layer specification](https://github.com/apple/foundationdb/blob/main/design/tuple.md)
  for the byte layout of each type.

  ## Ordering

  Compare packed binaries byte by byte as unsigned bytes. This compares
  tuple elements from left to right, recursively. The first unequal element
  decides the order. A binary sorts before a nested tuple because `01 < 05`.
  When one tuple contains all the leading elements of another, the shorter
  tuple sorts first. This differs from Elixir's native tuple comparison,
  which compares tuple sizes first.

  Binaries retain their byte order. At the first difference, an escaped
  zero (`00 FF`) sorts before any nonzero byte. After a binary terminator
  (`00`), the input ends or the next byte is smaller than `FF`. Each
  possibility sorts before the `FF` in an escaped zero.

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

      05 01 61 00 01 62 00 00   05 01 63 00

  In contrast, `prefix: {{"a", "b"}, {"c"}}` appends a closing `00` after
  `"c"`. It excludes `{{"a", "b"}, {"c", "d"}}`, which the pattern matches
  with `"d"` bound to `:"$1"`.
  """

  @doc """
  Encodes a tuple as a lexicographically ordered binary.

  Raises `ArgumentError` (`badarg`) for an invalid tuple or element.

      iex> Vdr.Tuple.pack({"a", {""}})
      <<1, 97, 0, 5, 1, 0, 0>>

      iex> Base.encode16(Vdr.Tuple.pack({<<0, 255>>}))
      "0100FFFF00"
  """
  @spec pack(tuple()) :: binary()
  def pack(tuple), do: Vdr.TS.tuple_pack(tuple)

  @doc """
  Decodes the entire binary as one tuple.

  Raises `ArgumentError` for an unknown tag, malformed payload or incomplete tuple.

      iex> Vdr.Tuple.unpack(<<>>)
      {}
      iex> Vdr.Tuple.unpack(<<5, 1, 0, 255, 0, 0>>)
      {{<<0>>}}
      iex> Vdr.Tuple.unpack(<<1, 0, 42>>)
      ** (ArgumentError) invalid packed tuple
  """
  @spec unpack(binary()) :: tuple()
  def unpack(bytes) do
    Vdr.TS.tuple_unpack(bytes)
  rescue
    ArgumentError -> raise ArgumentError, "invalid packed tuple"
  end

  @doc """
  Returns binary bounds for a tuple and all its top-level extensions.

  The inclusive lower bound includes the packed prefix itself. Append `FF`
  to obtain the exclusive upper bound. This excludes escaped zeros that
  continue the last binary. For example, `{"a"}` and `{<<97, 0>>}` both
  start with `01 61 00`, but only the first falls in `range({"a"})`.
  The empty tuple matches every tuple.

      iex> Vdr.Tuple.range({"a"})
      [min: {:included, <<1, 97, 0>>}, max: {:excluded, <<1, 97, 0, 255>>}]

      iex> Vdr.Tuple.range({})
      [min: :unbounded, max: :unbounded]
  """
  @spec range(tuple()) :: keyword()
  def range(prefix) do
    case pack(prefix) do
      "" ->
        [min: :unbounded, max: :unbounded]

      lower ->
        [min: {:included, lower}, max: {:excluded, lower <> <<255>>}]
    end
  end
end
