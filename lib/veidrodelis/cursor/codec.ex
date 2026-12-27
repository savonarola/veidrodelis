defmodule Vdr.Cursor.Codec do
  @moduledoc false
  alias Vdr.Cursor
  alias Vdr.Tuple, as: T

  # Vdr.Tuple packs {version, kind, {{field_id, value}, ...}}.
  # Add optional fields with new IDs. Bump the version if ignoring a field
  # would change which rows the reader returns or where it resumes.
  @version 1
  @kinds %{done: 0, keys: 1, set: 2, hash: 3, list: 4, zset: 5}
  @db 1
  @key 2
  @position 3
  @options %{
    encoding: 10,
    direction: 11,
    prefix: 12,
    from: 13,
    match: 14,
    match_object: 15,
    order_by: 16,
    min_score: 17,
    max_score: 18
  }
  @known [@db, @key, @position] ++ Map.values(@options)
  @enums %{
    encoding: %{binary: 0, tuple: 1},
    direction: %{asc: 0, desc: 1},
    order_by: %{member: 0, score: 1},
    from: %{inclusive: 0, exclusive: 1}
  }
  @scalar_tags [:utf8, :uuid, :versionstamp, :f32, :f64]

  @spec encode(Cursor.t() | :done) :: binary()
  def encode(:done), do: T.pack({@version, @kinds.done, {}})

  def encode(%Cursor{db: db, scan: {kind, key, opts}, position: position})
      when is_integer(db) and db in 0..0xFFFF_FFFF_FFFF_FFFF do
    fields =
      for {name, value} <- opts, do: {Map.fetch!(@options, name), encode_option(name, value)}

    fields = if is_nil(key), do: fields, else: [{@key, key} | fields]
    fields = [{@db, db}, {@position, encode_position(position)} | fields]
    T.pack({@version, Map.fetch!(@kinds, kind), List.to_tuple(Enum.sort(fields))})
  end

  def encode(_), do: invalid()

  @spec decode(Veidrodelis.instance_id(), binary()) :: Cursor.t() | :done
  def decode(source, bytes) when is_binary(bytes) do
    case T.unpack(bytes) do
      {@version, code, fields} when is_tuple(fields) ->
        kind = lookup(@kinds, code)
        fields = Enum.reduce(Tuple.to_list(fields), %{}, &add_field/2)
        restore(source, kind, fields)

      {version, _, _} when is_integer(version) and version != @version ->
        raise ArgumentError, "unsupported cursor schema version #{version}"

      _ ->
        invalid()
    end
  end

  def decode(_, _), do: invalid()

  defp add_field({id, value}, acc) when is_integer(id) and id > 0 do
    cond do
      id not in @known -> acc
      Map.has_key?(acc, id) -> invalid()
      true -> Map.put(acc, id, value)
    end
  end

  defp add_field(_, _), do: invalid()

  defp restore(_, :done, fields) when map_size(fields) == 0, do: :done

  defp restore(source, kind, %{@db => db, @position => position} = fields)
       when kind != :done and is_integer(db) and db in 0..0xFFFF_FFFF_FFFF_FFFF do
    key =
      case {kind, Map.fetch(fields, @key)} do
        {:keys, :error} -> nil
        {collection, {:ok, key}} when collection != :keys and is_binary(key) -> key
        _ -> invalid()
      end

    opts =
      for {name, id} <- @options,
          Map.has_key?(fields, id),
          do: {name, decode_option(name, fields[id], kind)}

    Cursor.restore(source, db, kind, key, opts, decode_position(position))
  end

  defp restore(_, _, _), do: invalid()

  defp lookup(codes, code) do
    Enum.find_value(codes, fn {name, id} -> if id == code, do: name end) || invalid()
  end

  defp encode_position({score, member}), do: {{:f64, score}, member}
  defp encode_position(position), do: position
  defp decode_position({{:f64, score}, member}), do: {score, member}
  defp decode_position(position), do: position

  defp encode_option(:encoding, {k, v}), do: {@enums.encoding[k], @enums.encoding[v]}
  defp encode_option(:from, {mode, start}), do: {@enums.from[mode], encode_number(start)}
  defp encode_option(name, value) when name in [:match, :match_object], do: pattern(value)
  defp encode_option(name, value) when is_map_key(@enums, name), do: @enums[name][value]
  defp encode_option(_, value), do: encode_number(value)

  defp decode_option(:encoding, {k, v}, _),
    do: {lookup(@enums.encoding, k), lookup(@enums.encoding, v)}

  defp decode_option(:from, {mode, start}, _),
    do: {lookup(@enums.from, mode), decode_number(start)}

  defp decode_option(:from, _, _), do: invalid()

  defp decode_option(name, value, kind) when name in [:match, :match_object],
    do: read_pattern(value, kind)

  defp decode_option(name, value, _) when is_map_key(@enums, name),
    do: lookup(@enums[name], value)

  defp decode_option(_, value, _), do: decode_number(value)

  defp encode_number(v) when is_float(v) or v in [:neg_inf, :pos_inf, :nan], do: {:f64, v}
  defp encode_number(v), do: v
  defp decode_number({:f64, v}), do: v
  defp decode_number(v), do: v

  # The instruction tag distinguishes a wildcard or binding from literal
  # binaries such as "_" and "$1". Typed tuple fields are single literals.
  defp pattern(:_), do: {0}
  defp pattern({tag, _} = literal) when tag in @scalar_tags, do: {2, literal}
  defp pattern(tuple) when is_tuple(tuple), do: {3, map_tuple(tuple, &pattern/1)}

  defp pattern(atom)
       when is_atom(atom) and atom not in [nil, true, false, :neg_inf, :pos_inf, :nan] do
    "$" <> digits = Atom.to_string(atom)
    {1, String.to_integer(digits)}
  end

  defp pattern(literal), do: {2, encode_number(literal)}

  defp read_pattern({0}, _), do: :_

  defp read_pattern({1, id}, _) when id in 0..255, do: String.to_atom("$#{id}")

  defp read_pattern({1, id}, _) when id in 256..0xFFFFFFFF,
    do: String.to_existing_atom("$#{id}")

  defp read_pattern({2, literal}, :score), do: decode_number(literal)
  defp read_pattern({2, {tag, _} = literal}, _) when tag in @scalar_tags, do: literal
  defp read_pattern({2, literal}, _) when not is_tuple(literal), do: literal

  defp read_pattern({3, {member, score}}, :zset),
    do: {read_pattern(member, :member), read_pattern(score, :score)}

  defp read_pattern({3, fields}, kind) when is_tuple(fields) and kind not in [:zset, :score],
    do: map_tuple(fields, &read_pattern(&1, :element))

  defp read_pattern(_, _), do: invalid()

  defp map_tuple(v, fun), do: v |> Tuple.to_list() |> Enum.map(fun) |> List.to_tuple()
  defp invalid, do: raise(ArgumentError, "invalid cursor binary")
end
