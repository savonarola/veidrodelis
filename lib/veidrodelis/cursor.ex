defmodule Vdr.Cursor do
  @moduledoc """
  An immutable scan position. Build one with `Veidrodelis.scan/3`,
  `sscan/4`, `hscan/4`, `zscan/4` or `lscan/4`. Read it with
  `Veidrodelis.next/2` or `Veidrodelis.all/1`.

  A cursor holds the query and the last position examined. It holds no lock
  or snapshot. Reusing an earlier cursor reads that range again. Concurrent
  writes can affect subsequent pages, particularly list positions.
  """
  alias Veidrodelis, as: V
  alias Vdr.Tuple, as: T

  @enforce_keys [:source, :db, :query, :scan]
  defstruct [:source, :db, :query, :scan, :position]
  @opaque t :: %__MODULE__{}
  @type page :: {:ok, list(), t() | :done} | {:error, term()}
  @typep kind :: :keys | :set | :hash | :list | :zset

  @doc false
  @spec describe(t() | :done) :: map()
  def describe(:done), do: %{status: :done}

  def describe(%__MODULE__{db: db, scan: {kind, key, opts}, position: position}) do
    {encoding, _} = encodings(kind, Keyword.get(opts, :encoding, :binary))

    position =
      case {encoding, position} do
        {:tuple, {score, member}} -> {score, T.unpack(member)}
        {:tuple, member} when is_binary(member) -> T.unpack(member)
        _ -> position
      end

    %{status: :active, db: db, kind: kind, key: key, options: Map.new(opts), position: position}
  end

  @doc false
  @spec restore(V.instance_id(), V.db(), kind(), V.key() | nil, keyword(), term()) :: t()
  def restore(source, db, kind, key, opts, position) do
    cursor = new(source, db, kind, key, opts)

    unless position === cursor.position or valid_position?(kind, opts, position),
      do: raise(ArgumentError, "invalid cursor position")

    %{cursor | position: position}
  end

  defp valid_position?(:list, _, index),
    do: is_integer(index) and index in 0..0xFFFF_FFFF_FFFF_FFFF

  defp valid_position?(:zset, opts, position) do
    if opts[:order_by] == :score do
      case position do
        {score, member} when is_float(score) or score in [:neg_inf, :pos_inf, :nan] ->
          valid_member?(:zset, opts, member)

        _ ->
          false
      end
    else
      valid_member?(:zset, opts, position)
    end
  end

  defp valid_position?(kind, opts, member), do: valid_member?(kind, opts, member)

  defp valid_member?(kind, opts, member) when is_binary(member) do
    {encoding, _} = encodings(kind, Keyword.get(opts, :encoding, :binary))
    if encoding == :tuple, do: T.unpack(member)
    true
  end

  defp valid_member?(_, _, _), do: false

  @doc false
  @spec new(
          V.instance_id(),
          V.db(),
          kind(),
          V.key() | nil,
          keyword()
        ) ::
          t()
  def new(source, db, kind, key, opts) do
    cursor = build(source, db, kind, key, opts)

    if is_nil(cursor.query.bounds),
      do: %{cursor | query: Vdr.TS.compile_scan(cursor.query)},
      else: cursor
  end

  @doc false
  @spec next(V.instance_id(), V.db(), kind(), V.key() | nil, keyword()) :: page()
  def next(source, db, kind, key, opts) do
    {limit, opts} = Keyword.pop_first(opts, :limit)

    unless is_integer(limit) and limit > 0,
      do: raise(ArgumentError, "expected a positive integer :limit")

    next(build(source, db, kind, key, opts), limit)
  end

  @doc false
  @spec all(V.instance_id(), V.db(), kind(), V.key() | nil, keyword()) ::
          {:ok, list()} | {:error, term()}
  def all(source, db, kind, key, opts) do
    {limit, opts} = Keyword.pop_first(opts, :limit, 512)
    all(build(source, db, kind, key, opts), limit)
  end

  defp build(source, db, kind, key, opts) do
    # A compiled query can discard prefix literals. Keep the original scan
    # options so a saved cursor can rebuild the query on another VM.
    scan = {kind, key, opts}

    {order, opts} =
      if kind == :zset,
        do: Keyword.split(opts, [:order_by, :min_score, :max_score]),
        else: {[], opts}

    opts = Keyword.validate!(opts, [:prefix, :from, :match, :match_object, :encoding, :direction])
    {encoding, value_encoding} = encodings(kind, Keyword.get(opts, :encoding, :binary))

    if kind != :keys and not is_binary(key),
      do: raise(ArgumentError, "expected a binary collection key")

    direction = Keyword.get(opts, :direction, :asc)
    unless direction in [:asc, :desc], do: raise(ArgumentError, "expected :asc or :desc")
    reverse = direction == :desc
    filter = Keyword.drop(opts, [:encoding, :direction])
    {scores, filter} = score_bounds(order, filter)

    {pattern, object, bounds, position} =
      case filter do
        [] ->
          {:_, true, [], nil}

        [prefix: prefix] when kind != :list and encoding == :tuple and is_tuple(prefix) ->
          {:_, true, T.range(prefix), nil}

        [prefix: prefix] when kind != :list ->
          {:_, true, [prefix: encode!(prefix, encoding, :prefix)], nil}

        [from: {mode, start}] when mode in [:inclusive, :exclusive] ->
          from(kind, mode, start, reverse, encoding)

        [{mode, pattern}] when mode in [:match, :match_object] ->
          type =
            case kind do
              :hash -> {encoding, value_encoding}
              :zset -> {encoding, :score}
              _ -> encoding
            end

          validate_pattern!(pattern, type)
          {pattern, mode == :match_object, nil, nil}

        _ ->
          raise ArgumentError, "expected at most one valid prefix, from, match or match_object"
      end

    query = %{
      kind: kind,
      key: key,
      packed: encoding == :tuple,
      packed_value: value_encoding == :tuple,
      pattern: pattern,
      object: object,
      reverse: reverse,
      scores: scores,
      bounds: bounds
    }

    %__MODULE__{source: source, db: db, scan: scan, query: query, position: position}
  end

  defp score_bounds([], filter), do: {nil, filter}
  defp score_bounds([order_by: :member], filter), do: {nil, filter}

  defp score_bounds(opts, filter) do
    unless opts[:order_by] == :score do
      raise ArgumentError,
            "expected order_by: :member or order_by: :score with optional score bounds"
    end

    min = if Keyword.has_key?(opts, :min_score), do: score(opts[:min_score])
    max = if Keyword.has_key?(opts, :max_score), do: score(opts[:max_score])

    case filter do
      [from: {mode, start}] when mode in [:inclusive, :exclusive] ->
        {{min, max, {score(start), mode == :inclusive}}, []}

      _ ->
        {{min, max, nil}, filter}
    end
  end

  defp score(s) when is_number(s), do: s * 1.0
  defp score(s) when s in [:neg_inf, :pos_inf], do: s
  defp score(_), do: raise(ArgumentError, "expected a numeric score, :neg_inf or :pos_inf")

  defp encodings(_, :binary), do: {:binary, :binary}

  defp encodings(:hash, {field, value})
       when field in [:binary, :tuple] and value in [:binary, :tuple],
       do: {field, value}

  defp encodings(:hash, _),
    do: raise(ArgumentError, "expected {field, value} encodings using :binary or :tuple")

  defp encodings(_, :tuple), do: {:tuple, :binary}
  defp encodings(_, _), do: raise(ArgumentError, "expected encoding: :binary or :tuple")

  defp encode!(b, :binary, _) when is_binary(b), do: b
  defp encode!(t, :tuple, _) when is_tuple(t), do: T.pack(t)

  defp encode!(_, encoding, option),
    do: raise(ArgumentError, "#{option} must be a #{encoding} for encoding: #{inspect(encoding)}")

  defp validate_pattern!(:_, _), do: :ok
  defp validate_pattern!(s, :score) when is_number(s) or s in [:neg_inf, :pos_inf, :nan], do: :ok
  defp validate_pattern!(v, :element) when is_nil(v) or is_boolean(v), do: :ok

  defp validate_pattern!({tag, _} = v, :element)
       when tag in [:utf8, :f32, :f64, :uuid, :versionstamp] do
    T.pack({v})
    :ok
  end

  defp validate_pattern!(n, :element) when is_integer(n) do
    T.pack({n})
    :ok
  end

  defp validate_pattern!(atom, _) when is_atom(atom) do
    with "$" <> digits <- Atom.to_string(atom),
         {n, ""} when n in 0..0xFFFFFFFF <- Integer.parse(digits),
         true <- Integer.to_string(n) == digits do
      :ok
    else
      _ -> raise ArgumentError, "expected :_ or a numbered binding such as :\"$1\""
    end
  end

  defp validate_pattern!({first, second}, {left, right}) do
    validate_pattern!(first, left)
    validate_pattern!(second, right)
  end

  defp validate_pattern!(b, type) when is_binary(b) and type in [:binary, :element], do: :ok

  defp validate_pattern!(t, type) when is_tuple(t) and type in [:tuple, :element] do
    Enum.each(Tuple.to_list(t), &validate_pattern!(&1, :element))
  end

  defp validate_pattern!(_, type),
    do: raise(ArgumentError, "match pattern must fit #{inspect(type)}")

  defp from(:list, mode, i, reverse, _) when is_integer(i) and i >= 0 do
    offset =
      cond do
        mode == :inclusive -> i
        reverse -> i - 1
        true -> i + 1
      end

    {:_, true, [], offset}
  end

  defp from(:list, _, _, _, _), do: raise(ArgumentError, "expected a non-negative list position")

  defp from(_, mode, start, reverse, encoding) do
    side = if reverse, do: :max, else: :min
    bound = if mode == :inclusive, do: :included, else: :excluded
    {:_, true, [{side, {bound, encode!(start, encoding, :from)}}], nil}
  end

  @doc false
  def legacy(source, db, kind, key, reverse, position, count, opts)
      when is_integer(count) and count >= 0 and (is_nil(position) or is_binary(position)) do
    cursor = new(source, db, kind, key, direction: if(reverse, do: :desc, else: :asc))
    cursor = %{cursor | position: position, query: %{cursor.query | bounds: opts}}

    with {:ok, rows, _} <- read(cursor, count, count, []) do
      if kind == :zset do
        {:ok, Enum.map(rows, fn {member, score} -> {score, member} end)}
      else
        {:ok, rows}
      end
    end
  end

  def legacy(_, _, _, _, _, _, _, _), do: {:error, "invalid position or count"}

  @doc false
  def all(cursor, size) when size == :infinity or (is_integer(size) and size > 0) do
    with {:ok, rows, :done} <- read(cursor, :infinity, size, []), do: {:ok, rows}
  end

  def all(_, _), do: raise(ArgumentError, "expected a positive page size or :infinity")

  @doc false
  def next(:done, _), do: {:ok, [], :done}

  def next(%__MODULE__{} = cursor, limit)
      when limit == :infinity or (is_integer(limit) and limit > 0),
      do: read(cursor, limit, 512, [])

  def next(_, _), do: raise(ArgumentError, "expected a cursor and a positive limit")

  defp read(:done, _, _, _), do: {:ok, [], :done}

  defp read(cursor, limit, size, acc) do
    batch = if size == :infinity, do: nil, else: size
    results = if limit == :infinity, do: batch, else: min(limit, size)

    with source when source != :not_connected <- V.read_source(cursor.source),
         {:ok, rows, position, query} <-
           Vdr.TS.match_page(source, cursor.db, cursor.query, cursor.position, {results, batch}) do
      remaining = if limit == :infinity, do: :infinity, else: limit - length(rows)
      next = if position == nil, do: :done, else: %{cursor | position: position, query: query}

      if next == :done or remaining == 0 do
        {:ok, Enum.reverse(acc, rows), next}
      else
        read(next, remaining, size, Enum.reverse(rows, acc))
      end
    else
      {:error, _} = error -> error
      reason -> {:error, reason}
    end
  end
end
