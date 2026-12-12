defmodule Vdr.RedisStream.CommandParser do
  @moduledoc """
  This is an internal module for parsing Redis commands into command tuples.

  Parses Redis replication stream commands into command tuples.
  """

  @doc """
  Parse a Redis command represented as a list of binary arguments into a command tuple.

  Returns `{:ok, command_tuple, affected_keys}` for all commands.
  Commands that TS skips return `{:ignored, args}`. Unknown commands return `{:generic, args}`.

  ## Examples

      iex> parse(["SET", "key", "value"])
      {:ok, {:set, "key", "value"}, ["key"]}

      iex> parse(["SADD", "myset", "m1", "m2"])
      {:ok, {:sadd, "myset", ["m1", "m2"]}, ["myset"]}

      iex> parse(["MOVE", "key", "3", "REPLACE"])
      {:ok, {:move_key, "key", 3}, ["key"]}

      iex> parse(["UNKNOWN", "arg"])
      {:ok, {:generic, ["UNKNOWN", "arg"]}, []}
  """
  @spec parse([binary()]) :: {:ok, tuple(), [binary()]}
  def parse(["SET", key, value | options]) when length(options) > 0 do
    ## We ignore expiration, because we never become a primary node.
    ## All deletion of keys must be issued by the node we are replica of.
    {:ok, {:set, key, value}, [key]}
  end

  def parse(["SET", key, value]), do: {:ok, {:set, key, value}, [key]}

  def parse(["MSET" | args]) do
    pairs = parse_pairs(args)
    keys = Enum.map(pairs, fn {k, _v} -> k end)
    {:ok, {:mset, pairs}, keys}
  end

  def parse(["MSETEX", numkeys | args]) do
    numkeys = String.to_integer(numkeys)
    {pair_args, _options} = Enum.split(args, numkeys * 2)
    pairs = parse_pairs(pair_args)
    keys = Enum.map(pairs, fn {k, _v} -> k end)
    {:ok, {:msetex, pairs}, keys}
  end

  def parse(["APPEND", key, value]), do: {:ok, {:append, key, value}, [key]}

  def parse(["SETRANGE", key, offset, value]) do
    {:ok, {:setrange, key, String.to_integer(offset), value}, [key]}
  end

  def parse(["SETBIT", key, offset, value]) do
    bit_value = String.to_integer(value)
    {:ok, {:setbit, key, String.to_integer(offset), bit_value}, [key]}
  end

  def parse(["BITOP", op, dest | sources]) do
    {:ok, {:bitop, String.upcase(op, :ascii), dest, sources}, [dest | sources]}
  end

  def parse(["BITFIELD", key | args]) do
    {:ok, {:bitfield, key, bitfield_writes(args, "WRAP")}, [key]}
  end

  def parse(["INCR", key]),
    do: {:ok, {:incr, key}, [key]}

  def parse(["INCRBY", key, increment]),
    do: {:ok, {:incrby, key, String.to_integer(increment)}, [key]}

  def parse(["DECR", key]), do: {:ok, {:decr, key}, [key]}

  def parse(["DECRBY", key, decrement]),
    do: {:ok, {:decrby, key, String.to_integer(decrement)}, [key]}

  def parse(["SETNX", key, value]), do: {:ok, {:setnx, key, value}, [key]}

  def parse(["MSETNX" | args]) do
    pairs = parse_pairs(args)
    keys = Enum.map(pairs, fn {k, _v} -> k end)
    {:ok, {:msetnx, pairs}, keys}
  end

  def parse(["LPUSH", key | values]), do: {:ok, {:lpush, key, values}, [key]}

  def parse(["RPUSH", key | values]), do: {:ok, {:rpush, key, values}, [key]}

  def parse(["LPUSHX", key | values]), do: {:ok, {:lpushx, key, values}, [key]}

  def parse(["RPUSHX", key | values]), do: {:ok, {:rpushx, key, values}, [key]}

  def parse(["LPOP", key]), do: {:ok, {:lpop, key}, [key]}

  def parse(["LPOP", key, count]), do: {:ok, {:lpop_count, key, String.to_integer(count)}, [key]}

  def parse(["RPOP", key]), do: {:ok, {:rpop, key}, [key]}

  def parse(["RPOP", key, count]), do: {:ok, {:rpop_count, key, String.to_integer(count)}, [key]}

  def parse(["LREM", key, count, value]) do
    {:ok, {:lrem, key, String.to_integer(count), value}, [key]}
  end

  def parse(["LTRIM", key, start, stop]) do
    {:ok, {:ltrim, key, String.to_integer(start), String.to_integer(stop)}, [key]}
  end

  def parse(["LSET", key, index, value]) do
    {:ok, {:lset, key, String.to_integer(index), value}, [key]}
  end

  def parse(["LINSERT", key, before_after, pivot, element]) do
    ba =
      case String.upcase(before_after) do
        "BEFORE" -> :before
        "AFTER" -> :after
      end

    {:ok, {:linsert, key, ba, pivot, element}, [key]}
  end

  def parse(["RPOPLPUSH", source, destination]) do
    {:ok, {:rpoplpush, source, destination}, [source, destination]}
  end

  def parse(["LMOVE", source_key, dest_key, wherefrom, whereto]) do
    wherefrom =
      case String.upcase(wherefrom) do
        "LEFT" -> :left
        "RIGHT" -> :right
      end

    whereto =
      case String.upcase(whereto) do
        "LEFT" -> :left
        "RIGHT" -> :right
      end

    {:ok, {:lmove, source_key, dest_key, wherefrom, whereto}, [source_key, dest_key]}
  end

  # Set commands
  def parse(["SADD", key | members]), do: {:ok, {:sadd, key, members}, [key]}

  def parse(["SREM", key | members]), do: {:ok, {:srem, key, members}, [key]}

  def parse(["SMOVE", source_key, dest_key, member]) do
    {:ok, {:smove, source_key, dest_key, member}, [source_key, dest_key]}
  end

  def parse(["SINTERSTORE", dest_key | source_keys]) do
    {:ok, {:sinterstore, dest_key, source_keys}, [dest_key | source_keys]}
  end

  def parse(["SUNIONSTORE", dest_key | source_keys]) do
    {:ok, {:sunionstore, dest_key, source_keys}, [dest_key | source_keys]}
  end

  def parse(["SDIFFSTORE", dest_key | source_keys]) do
    {:ok, {:sdiffstore, dest_key, source_keys}, [dest_key | source_keys]}
  end

  # Sorted set commands
  def parse(["ZADD", key | args]) do
    {options, members} = parse_zadd_args(args)
    {:ok, {:zadd, key, members, options}, [key]}
  end

  def parse(["ZINCRBY", key, increment, member]) do
    {:ok, {:zincrby, key, parse_float(increment), member}, [key]}
  end

  def parse(["ZREM", key | members]), do: {:ok, {:zrem, key, members}, [key]}

  def parse(["ZPOPMAX", key]) do
    {:ok, {:zpopmax, key, 1}, [key]}
  end

  def parse(["ZPOPMAX", key, count]) do
    {:ok, {:zpopmax, key, String.to_integer(count)}, [key]}
  end

  def parse(["ZPOPMIN", key]) do
    {:ok, {:zpopmin, key, 1}, [key]}
  end

  def parse(["ZPOPMIN", key, count]) do
    {:ok, {:zpopmin, key, String.to_integer(count)}, [key]}
  end

  def parse(["ZREMRANGEBYRANK", key, start, stop]) do
    {:ok, {:zremrangebyrank, key, String.to_integer(start), String.to_integer(stop)}, [key]}
  end

  def parse(["ZREMRANGEBYSCORE", key, min_str, max_str]) do
    min_bound = parse_score_bound(min_str, :neg_inf)
    max_bound = parse_score_bound(max_str, :pos_inf)
    {:ok, {:zremrangebyscore, key, min_bound, max_bound}, [key]}
  end

  def parse(["ZREMRANGEBYLEX", key, min_str, max_str]) do
    min_bound = parse_lex_bound(min_str)
    max_bound = parse_lex_bound(max_str)
    {:ok, {:zremrangebylex, key, min_bound, max_bound}, [key]}
  end

  def parse(["ZRANGESTORE", dest_key, source_key, min_str, max_str | options]) do
    opts = (options || []) |> Enum.map(&String.upcase/1)

    {min_str, max_str} =
      if "BYSCORE" in opts do
        {decimal_bound(min_str), decimal_bound(max_str)}
      else
        {min_str, max_str}
      end

    {:ok, {:zrangestore, dest_key, source_key, min_str, max_str, opts}, [dest_key, source_key]}
  end

  def parse(["ZUNIONSTORE", destination, numkeys | rest]) do
    parse_zstore_command(destination, String.to_integer(numkeys), rest, :union)
  end

  def parse(["ZINTERSTORE", destination, numkeys | rest]) do
    parse_zstore_command(destination, String.to_integer(numkeys), rest, :inter)
  end

  def parse(["ZDIFFSTORE", dest_key, _numkeys | source_keys]) do
    {:ok, {:zdiffstore, dest_key, source_keys}, [dest_key | source_keys]}
  end

  def parse(["HSET", key | args]) do
    fields = parse_pairs(args)
    {:ok, {:hmset, key, fields}, [key]}
  end

  def parse(["HMSET", key | args]) do
    fields = parse_pairs(args)
    {:ok, {:hmset, key, fields}, [key]}
  end

  def parse(["HSETNX", key, field, value]) do
    {:ok, {:hsetnx, key, field, value}, [key]}
  end

  def parse(["HINCRBY", key, field, increment]) do
    {:ok, {:hincrby, key, field, String.to_integer(increment)}, [key]}
  end

  def parse(["HDEL", key | fields]), do: {:ok, {:hdel, key, fields}, [key]}

  def parse(["HGETDEL", key | rest]) do
    fields = extract_hexpire_fields(rest)
    {:ok, {:hgetdel, key, fields}, [key]}
  end

  def parse(["HPEXPIREAT", key, timestamp_ms | rest]) do
    {condition, fields} = parse_hexpire_args(rest)
    {:ok, {:hpexpireat, key, String.to_integer(timestamp_ms), condition, fields}, [key]}
  end

  def parse(["HPERSIST", key | rest]) do
    {_condition, fields} = parse_hexpire_args(rest)
    {:ok, {:hpersist, key, fields}, [key]}
  end

  def parse(["HSETEX", key | args]) do
    parse_hsetex(key, args)
  end

  def parse(["DEL" | keys]), do: {:ok, {:del, keys}, keys}

  def parse(["UNLINK" | keys]), do: {:ok, {:del, keys}, keys}

  def parse(["COPY", source, destination | options]) do
    options = Enum.map(options, &String.upcase(&1, :ascii))
    command = {:copy, source, destination, "REPLACE" in options}

    case Enum.drop_while(options, &(&1 != "DB")) do
      ["DB", db | _] ->
        {:ok, Tuple.insert_at(command, 4, String.to_integer(db)), [source, destination]}

      [] ->
        {:ok, command, [source, destination]}
    end
  end

  def parse(["RENAME", old_key, new_key]) do
    {:ok, {:rename, old_key, new_key}, [old_key, new_key]}
  end

  def parse(["RENAMENX", old_key, new_key]) do
    {:ok, {:renamenx, old_key, new_key}, [old_key, new_key]}
  end

  def parse(["MOVE", key, target_db]) do
    {:ok, {:move_key, key, String.to_integer(target_db)}, [key]}
  end

  def parse(["MOVE", key, target_db, option] = args) do
    if String.upcase(option, :ascii) == "REPLACE" do
      parse(["MOVE", key, target_db])
    else
      {:ok, {:generic, args}, []}
    end
  end

  def parse(["PEXPIREAT", key, timestamp_ms]) do
    {:ok, {:pexpireat, key, String.to_integer(timestamp_ms)}, [key]}
  end

  def parse(["PERSIST", key]) do
    {:ok, {:persist, key}, [key]}
  end

  def parse(["FLUSHALL" | _options]) do
    {:ok, {:flushall}, []}
  end

  def parse(["MULTI"]), do: {:ok, {:multi}, []}
  def parse(["EXEC"]), do: {:ok, {:exec}, []}

  def parse(["FLUSHDB" | _options]) do
    {:ok, {:flushdb}, []}
  end

  def parse(["SWAPDB", db1, db2]) do
    {:ok, {:swapdb, String.to_integer(db1), String.to_integer(db2)}, []}
  end

  def parse([name | _] = args)
      when name in ~w(FUNCTION PUBLISH SPUBLISH XADD XDEL XTRIM XACK XGROUP XCLAIM XAUTOCLAIM XSETID) do
    {:ok, {:ignored, args}, []}
  end

  def parse(args) do
    {:ok, {:generic, args}, []}
  end

  # Helper functions

  defp parse_pairs([]), do: []
  defp parse_pairs([k, v | rest]), do: [{k, v} | parse_pairs(rest)]

  defp parse_zadd_args(args) do
    {options, rest} = extract_zadd_options(args, [])
    members = parse_score_member_pairs(rest)
    {options, members}
  end

  defp extract_zadd_options([], acc), do: {Enum.reverse(acc), []}

  defp extract_zadd_options([arg | rest] = all_args, acc) do
    case String.upcase(arg) do
      "NX" -> extract_zadd_options(rest, [:nx | acc])
      "XX" -> extract_zadd_options(rest, [:xx | acc])
      "GT" -> extract_zadd_options(rest, [:gt | acc])
      "LT" -> extract_zadd_options(rest, [:lt | acc])
      "CH" -> extract_zadd_options(rest, [:ch | acc])
      "INCR" -> extract_zadd_options(rest, [:incr | acc])
      # Not an option, start of score-member pairs
      _ -> {Enum.reverse(acc), all_args}
    end
  end

  defp parse_score_member_pairs([]), do: []

  defp parse_score_member_pairs([score_str, member | rest]) do
    score = parse_float(score_str)
    [{score, member} | parse_score_member_pairs(rest)]
  end

  # Redis forwards client arguments verbatim, so keywords may arrive in any case.
  defp upcase(arg), do: String.upcase(arg, :ascii)

  defp parse_float("nan"), do: :nan

  defp parse_float(bin) when is_binary(bin) do
    case parse_double(bin) do
      :infinity -> :pos_inf
      :neg_infinity -> :neg_inf
      float -> float
    end
  end

  # Parses a double the way Redis does (strtod): infinities in any case,
  # optional sign, optional leading digits ("5", ".5", "1e3"). Raises on
  # input Redis would have rejected.
  defp parse_double(str) do
    case String.downcase(str, :ascii) do
      inf when inf in ["inf", "+inf", "infinity", "+infinity"] ->
        :infinity

      inf when inf in ["-inf", "-infinity"] ->
        :neg_infinity

      "0x" <> digits ->
        parse_hex_float(digits)

      "+0x" <> digits ->
        parse_hex_float(digits)

      "-0x" <> digits ->
        -parse_hex_float(digits)

      lower ->
        normalized =
          case lower do
            "." <> _ -> "0" <> lower
            "+." <> rest -> "0." <> rest
            "-." <> rest -> "-0." <> rest
            "+" <> rest -> rest
            _ -> lower
          end

        case Float.parse(normalized) do
          {float, ""} -> float
          {float, "."} -> float
          _ -> raise ArgumentError, "invalid double: #{inspect(str)}"
        end
    end
  end

  defp parse_hex_float(digits) do
    {mantissa, exponent} =
      case :binary.split(digits, "p") do
        [mantissa, exponent] -> {mantissa, String.to_integer(exponent)}
        [mantissa] -> {mantissa, 0}
      end

    {integer, fraction} =
      case :binary.split(mantissa, ".") do
        [integer, fraction] -> {integer, fraction}
        [integer] -> {integer, ""}
      end

    significand = String.to_integer(integer <> fraction, 16)
    power = exponent - 4 * byte_size(fraction)

    cond do
      significand == 0 ->
        0.0

      power > 1024 ->
        raise ArgumentError, "hexadecimal score out of range"

      power >= 0 ->
        Bitwise.bsl(significand, power) / 1

      power + 4 * byte_size(mantissa) < -1075 ->
        0.0

      true ->
        # n / 2^k = n * 5^k / 10^k. Round once using the decimal float parser.
        decimal = Integer.to_string(significand * Integer.pow(5, -power))
        {value, ""} = Float.parse(decimal <> "e" <> Integer.to_string(power))
        value
    end
  end

  defp parse_zstore_command(dest_key, numkeys, args, type) do
    {source_keys, rest} = Enum.split(args, numkeys)

    {weights, rest} =
      case rest do
        [option | tail] ->
          if upcase(option) == "WEIGHTS" do
            {weight_strs, rest} = Enum.split(tail, numkeys)
            {Enum.map(weight_strs, &parse_float/1), rest}
          else
            {nil, rest}
          end

        [] ->
          {nil, []}
      end

    aggregate =
      case rest do
        [option, agg_str] ->
          "AGGREGATE" = upcase(option)

          case upcase(agg_str) do
            "SUM" -> :sum
            "MIN" -> :min
            "MAX" -> :max
          end

        _ ->
          nil
      end

    # Default weights to 1.0 for each key if not provided
    weights_list = weights || Enum.map(source_keys, fn _ -> 1.0 end)
    # Default aggregate to :sum if not provided
    aggregate_atom = aggregate || :sum

    command =
      case type do
        :union ->
          {:zunionstore, dest_key, source_keys, weights_list, aggregate_atom}

        :inter ->
          {:zinterstore, dest_key, source_keys, weights_list, aggregate_atom}
      end

    {:ok, command, [dest_key | source_keys]}
  end

  defp parse_hsetex(key, args) do
    # Extract FNX/FXX options and skip TTL options
    {nx_or_xx, rest} = extract_hsetex_options(args)

    # Should now be at ["FIELDS", numfields, field, value, ...]
    with [keyword, _numfields | field_value_args] <- rest,
         "FIELDS" <- upcase(keyword) do
      {:ok, {:hsetex, key, nx_or_xx, parse_pairs(field_value_args)}, [key]}
    else
      # Malformed HSETEX, treat as generic
      _ -> {:ok, {:generic, ["HSETEX", key | args]}, []}
    end
  end

  defp extract_hsetex_options(args) do
    extract_hsetex_options(args, nil)
  end

  # Parse HEXPIRE/HEXPIREAT/HPEXPIRE/HPEXPIREAT/HPERSIST args:
  # [NX | XX | GT | LT] FIELDS numfields field [field ...]
  defp parse_hexpire_args(args) do
    {condition, rest} = extract_hexpire_condition(args)
    fields = extract_hexpire_fields(rest)
    {condition, fields}
  end

  defp extract_hexpire_condition([arg | rest]) do
    case String.upcase(arg) do
      "NX" -> {:nx, rest}
      "XX" -> {:xx, rest}
      "GT" -> {:gt, rest}
      "LT" -> {:lt, rest}
      _ -> {nil, [arg | rest]}
    end
  end

  defp extract_hexpire_condition([]), do: {nil, []}

  defp extract_hexpire_fields([keyword, _numfields | fields]) do
    if upcase(keyword) == "FIELDS", do: fields, else: []
  end

  defp extract_hexpire_fields(_), do: []

  defp extract_hsetex_options([], nx_or_xx), do: {nx_or_xx, []}

  defp extract_hsetex_options([arg | rest] = all_args, nx_or_xx) do
    case String.upcase(arg) do
      "FNX" -> extract_hsetex_options(rest, :nx)
      "FXX" -> extract_hsetex_options(rest, :xx)
      "NX" -> extract_hsetex_options(rest, nx_or_xx)
      "XX" -> extract_hsetex_options(rest, nx_or_xx)
      "KEEPTTL" -> extract_hsetex_options(rest, nx_or_xx)
      # These options have a value after them, skip both
      # "EX" -> extract_hsetex_options(Enum.drop(rest, 1), nx_or_xx)
      # "PX" -> extract_hsetex_options(Enum.drop(rest, 1), nx_or_xx)
      # "EXAT" -> extract_hsetex_options(Enum.drop(rest, 1), nx_or_xx)
      # in replication, all expiration options are converted to PXAT
      "PXAT" -> extract_hsetex_options(Enum.drop(rest, 1), nx_or_xx)
      # Not an option, return remaining args
      _ -> {nx_or_xx, all_args}
    end
  end

  defp decimal_bound("(" <> value), do: "(" <> decimal_bound(value)

  defp decimal_bound(value) do
    case parse_double(value) do
      :infinity ->
        "inf"

      :neg_infinity ->
        "-inf"

      score ->
        Float.to_string(score)
    end
  end

  defp bitfield_writes([], _mode), do: []

  defp bitfield_writes([command | args], mode) do
    case {String.upcase(command, :ascii), args} do
      {"OVERFLOW", [next | rest]} ->
        bitfield_writes(rest, String.upcase(next, :ascii))

      {"GET", [_type, _offset | rest]} ->
        bitfield_writes(rest, mode)

      {op, [<<sign, width::binary>>, offset, value | rest]} when op in ["SET", "INCRBY"] ->
        width = String.to_integer(width)

        start =
          case offset do
            "#" <> index -> width * String.to_integer(index)
            index -> String.to_integer(index)
          end

        [
          {op == "INCRBY", sign == ?i, width, start, String.to_integer(value), mode}
          | bitfield_writes(rest, mode)
        ]
    end
  end

  defp parse_score_bound("(" <> value, _), do: {:excluded, parse_double(value)}

  defp parse_score_bound(value, unbounded) do
    case parse_float(value) do
      ^unbounded -> :unbounded
      score -> {:included, score}
    end
  end

  # Parse lexicographic bound from string to Bound tuple
  # Returns: :unbounded | {:included, value} | {:excluded, value}
  # Syntax: - (unbounded min), + (unbounded max), [value (inclusive), (value (exclusive)
  defp parse_lex_bound(str) do
    cond do
      str == "-" or str == "+" ->
        :unbounded

      String.starts_with?(str, "[") ->
        value = String.slice(str, 1..-1//1)
        {:included, value}

      String.starts_with?(str, "(") ->
        value = String.slice(str, 1..-1//1)
        {:excluded, value}

      # Default to inclusive if no prefix
      true ->
        {:included, str}
    end
  end
end
