defmodule Vdr.CollectionTest do
  use ExUnit.Case, async: true
  alias Veidrodelis, as: V
  alias Vdr.Tuple, as: T

  setup do
    {:ok, store} = V.standalone_storage()
    %{s: store}
  end

  test "one-shot scans select keys and collections with their usual options", %{s: s} do
    for k <- ~w(a1 a2 b), do: V.set(s, 0, k, "")
    assert {:ok, ["a2"], rest} = V.next(s, 0, direction: :desc, prefix: "a", limit: 1)
    assert {:ok, ["a1"], :done} = V.next(rest, 1)
    assert {:ok, ~w(a1 a2 b)} = V.all(s, 0, [])

    V.hset(s, 0, "h", [{T.pack({"x", 1}), "ok"}, {T.pack({"x", 2}), "no"}])

    assert {:ok, [[1]], :done} =
             V.hnext(s, 0, "h",
               encoding: {:tuple, :binary},
               match: {{"x", :"$1"}, "ok"},
               limit: 10
             )

    assert V.hall(s, 0, "h") == V.all(V.hscan(s, 0, "h"))
    V.rpush(s, 0, "l", ~w(a b c))
    assert {:ok, ~w(b c)} = V.lall(s, 0, "l", from: {:exclusive, 0}, limit: 1)
    V.zadd(s, 0, "z", [{3, "a"}, {1, "b"}, {2, "c"}])

    assert {:ok, [{"c", 2.0}, {"a", 3.0}]} =
             V.zall(s, 0, "z",
               order_by: :score,
               min_score: 2,
               match_object: :_,
               limit: :infinity
             )

    assert {:ok, [{"b", 1.0}], rest} = V.znext(s, 0, "z", order_by: :score, limit: 1)
    assert {:ok, [{"c", 2.0}, {"a", 3.0}]} = V.all(rest)
    assert {:ok, [], :done} = V.snext(s, 0, "missing", limit: 1)
    assert {:error, _} = V.sall(s, 0, "h")
  end

  test "one-shot match continuations own their literals and reuse the compiled query", %{s: s} do
    literal = :binary.copy("x", 100)
    key = :binary.copy("k", 100)
    members = for i <- 1..4, do: T.pack({"g", i, if(i == 2, do: "skip", else: literal)})
    {:ok, 4} = V.sadd(s, 0, key, members)

    assert {:ok, [[1]], rest} =
             Task.async(fn ->
               V.snext(s, 0, :binary.copy("k", 100),
                 encoding: :tuple,
                 match: {"g", :"$1", :binary.copy("x", 100)},
                 limit: 1
               )
             end)
             |> Task.await()

    assert is_reference(rest.query)
    assert {:ok, [[3]], last} = V.next(rest, 1)
    assert rest.query == last.query
    assert {:ok, [[4]], :done} = V.next(last, 1)
    assert {:ok, [[3], [4]]} = V.all(rest)
  end

  test "one-shot next counts matches across pages and all counts examined entries", %{s: s} do
    rows = List.duplicate(T.pack({"skip", 0}), 512) ++ Enum.map(1..3, &T.pack({"ok", &1}))
    {:ok, 515} = V.rpush(s, 0, "l", rows)
    opts = [encoding: :tuple, match: {"ok", :"$1"}]
    assert {:ok, [[1], [2]], rest} = V.lnext(s, 0, "l", [limit: 2] ++ opts)
    assert {:ok, [[3]]} = V.all(rest)

    for limit <- [1, 512, :infinity] do
      assert {:ok, [[1], [2], [3]]} = V.lall(s, 0, "l", [limit: limit] ++ opts)
    end

    V.rpush(s, 0, "l", [<<5>>])
    assert {:error, :invalid_tuple} = V.lall(s, 0, "l", opts)
  end

  test "one-shot scans reject invalid limits, keys and filters", %{s: s} do
    for opts <- [[], [limit: 0], [limit: :infinity], [limit: 1, limit: 2]] do
      assert_raise ArgumentError, fn -> V.next(s, 0, opts) end
      assert_raise ArgumentError, fn -> V.snext(s, 0, "s", opts) end
    end

    assert_raise ArgumentError, fn -> V.lall(s, 0, "l", prefix: "a") end
    assert_raise ArgumentError, fn -> V.sall(s, 0, nil) end

    for opts <- [
          [limit: -1],
          [set: "s"],
          [order_by: :score],
          [prefix: "a", match: :_],
          [unknown: 1]
        ] do
      assert_raise ArgumentError, fn -> V.all(s, 0, opts) end
    end
  end

  test "single field projections handle every scalar and fall back for nested fields", %{s: s} do
    fields = [
      nil,
      false,
      true,
      -Integer.pow(2, 63),
      Integer.pow(2, 64) - 1,
      Integer.pow(2, 80),
      <<0, 255>>,
      {:utf8, "λ"},
      {:f32, 1.5},
      {:f64, -2.0},
      {:uuid, <<5::128>>},
      {:versionstamp, <<6::96>>},
      {},
      {1, {nil, "x"}}
    ]

    rows = Enum.map(fields, &{7, &1}) ++ [{7}, {7, 1, 2}, {8, 3}]
    packed = Enum.map(rows, &T.pack/1)
    {:ok, _} = V.sadd(s, 0, "s", packed)
    for key <- packed, do: V.set(s, 1, key, "v")
    opts = [encoding: :tuple, match: {7, :"$9"}]
    expected = for {7, field} <- Enum.sort_by(rows, &T.pack/1), do: [field]

    for cursor <- [V.sscan(s, 0, "s", opts), V.scan(s, 1, opts)] do
      assert {:ok, ^expected} = V.all(cursor, limit: 1)
      assert {:ok, ^expected} = V.all(cursor, limit: :infinity)
    end

    {:ok, _} = V.rpush(s, 0, "l", Enum.map(fields, &T.pack({&1})))

    assert V.all(V.lscan(s, 0, "l", encoding: :tuple, match: {:"$1"})) ==
             {:ok, Enum.map(fields, &[&1])}
  end

  test "flat projections preserve binding order, arity and nested bindings", %{s: s} do
    rows = [{1, 2, 3}, {4, {}, 5}, {{6}, 7, {8, 9}}, {{10}}, {1, 2}, {1, 2, 3, 4}]
    {:ok, _} = V.rpush(s, 0, "l", Enum.map(rows, &T.pack/1))
    scan = fn p -> V.lscan(s, 0, "l", encoding: :tuple, match: p) |> V.all(limit: 2) end
    assert {:ok, [[3, 1], [5, 4], [{8, 9}, {6}]]} = scan.({:"$7", :_, :"$2"})
    assert {:ok, [[], [], []]} = scan.({:_, :_, :_})
    assert {:ok, []} = scan.({:"$1", :_, :"$1"})
    assert {:ok, [[2]]} = scan.({1, :"$1", 3})
  end

  test "compiled queries own their literals and can be reused after writes", %{s: s} do
    cursor =
      Task.async(fn ->
        key = :binary.copy("k", 100)
        literal = :binary.copy("a", 100)
        V.sscan(s, 0, key, encoding: :tuple, match: {1, :"$1", literal})
      end)
      |> Task.await()

    key = :binary.copy("k", 100)
    row = fn i -> T.pack({1, i, :binary.copy("a", 100)}) end
    {:ok, 2} = V.sadd(s, 0, key, [row.(1), row.(3)])
    assert {:ok, [[1]], rest} = V.next(cursor, 1)
    assert is_reference(cursor.query)
    assert cursor.query == rest.query
    {:ok, 1} = V.sadd(s, 0, key, [row.(2)])
    assert {:ok, [[2], [3]]} = V.all(rest)
    assert {:ok, [[1], [2], [3]]} = Task.async(fn -> V.all(cursor) end) |> Task.await()
  end

  test "fast projections reject malformed trailing fields even on an arity mismatch", %{s: s} do
    {:ok, 1} = V.sadd(s, 0, "s", [T.pack({7, 0}) <> <<0x16, 1>>])

    for pattern <- [{7, :"$1"}, {7, :_, :"$1"}] do
      cursor = V.sscan(s, 0, "s", encoding: :tuple, match: pattern)
      assert {:error, :invalid_tuple} = V.all(cursor)
    end
  end

  test "range reads preserve order across list chunks and sorted set nodes", %{s: s} do
    members = for i <- 0..4095, do: <<i::16>>
    scores = Enum.with_index(members, fn member, i -> {div(i, 2) * 1.0, member} end)
    assert {:ok, 4096} = V.rpush(s, 0, "l", members)
    assert {:ok, 4096} = V.zadd(s, 0, "z", Enum.reverse(scores))

    expected = Enum.slice(members, 62..4033)
    scored = for {score, member} <- Enum.slice(scores, 62..4033), do: {member, score}
    assert {:ok, ^expected} = V.lrange(s, 0, "l", 62, -63)
    assert {:ok, ^expected} = V.zrange(s, 0, "z", 62, -63, false)
    assert {:ok, ^scored} = V.zrange(s, 0, "z", 62, -63, true)
    assert {:ok, ^scored} = V.zrangebyscore(s, 0, "z", 31.0, 2016.0, true)
    assert {:ok, []} = V.lrange(s, 0, "l", 4096, -1)
    assert {:ok, []} = V.zrange(s, 0, "z", 2, 1, true)
  end

  test "returned collection binaries survive replacement and deletion", %{s: s} do
    field = :binary.copy(<<0, 255>>, 4096)
    value = :binary.copy("v", 8193)
    assert {:ok, _} = V.sadd(s, 0, "s", [field])
    assert {:ok, _} = V.rpush(s, 0, "l", [value])
    assert {:ok, _} = V.hset(s, 0, "h", field, value)
    assert {:ok, _} = V.zadd(s, 0, "z", [{1.0, field}])

    assert {:ok, [member]} = V.smembers(s, 0, "s")
    assert {:ok, [item]} = V.lrange(s, 0, "l", 0, -1)
    assert {:ok, [random]} = V.hrandfield(s, 0, "h", 1, true)
    assert {:ok, [ranked]} = V.zrange(s, 0, "z", 0, -1, true)

    assert {:ok, [{:ok, [pair]}, {:ok, [page]}]} =
             V.read_tx(s, 0, [{:hfirst, "h", 1}, {:zfirst, "z", 1}])

    assert {:ok, _} = V.hset(s, 0, "h", field, "new")
    assert {:ok, _} = V.flushdb(s, 0)
    :erlang.garbage_collect()
    assert member == field
    assert item == value
    assert pair == {field, value}
    assert random == pair
    assert ranked == {field, 1.0}
    assert page == {1.0, field}
  end

  defp restore(store, cursor) do
    V.cursor_from_binary(store, V.cursor_to_binary(cursor))
  end

  test "saved matches rebuild the query and resume on a different store", %{s: s} do
    {:ok, other} = V.standalone_storage()
    opts = [encoding: :tuple, match: {{"uk", "london"}, :"$1", "active"}]
    member = fn id -> T.pack({{"uk", "london"}, id, "active"}) end
    V.sadd(s, 2, "users", [member.(1), member.(4)])
    cursor = V.sscan(s, 2, "users", opts)
    assert {:ok, [[1]], rest} = V.snext(s, 2, "users", [limit: 1] ++ opts)
    assert V.cursor_to_binary(cursor) == V.cursor_to_binary(V.sscan(other, 2, "users", opts))

    assert V.cursor_inspect(rest) == %{
             status: :active,
             db: 2,
             kind: :set,
             key: "users",
             options: Map.new(opts),
             position: {{"uk", "london"}, 1, "active"}
           }

    start = restore(other, cursor)
    resumed = restore(other, rest)
    assert is_reference(resumed.query) and resumed.query != rest.query

    V.sadd(other, 2, "users", [
      member.(0),
      member.(3),
      member.(5),
      T.pack({{"uk", "london"}, 2, "inactive"}),
      T.pack({{"uk", "oxford"}, 6, "active"})
    ])

    assert {:ok, [[0], [3], [5]]} = V.all(start)
    assert {:ok, [[3], [5]]} = V.all(resumed, limit: 1)
    assert {:ok, [[4]]} = V.all(rest)
    assert :done = restore(other, :done)
    assert V.cursor_inspect(:done) == %{status: :done}
  end

  test "cursor binaries preserve bounds, list indices and score ties", %{s: s} do
    for k <- ~w(a b1 b2 c), do: V.set(s, 0, k, "")
    assert {:ok, ["b2"], keys} = V.next(s, 0, direction: :desc, prefix: "b", limit: 1)
    assert {:ok, ["b1"]} = V.all(restore(s, keys))

    V.hset(s, 0, "h", [{T.pack({1}), "a"}, {T.pack({2}), "b"}])

    assert {:ok, [{{1}, "a"}], hash} =
             V.hnext(s, 0, "h", encoding: {:tuple, :binary}, match_object: :_, limit: 1)

    assert {:ok, [{{2}, "b"}]} = V.all(restore(s, hash))

    V.rpush(s, 0, "l", ~w(a b c d))
    list = V.lscan(s, 0, "l", direction: :desc, from: {:exclusive, 3})
    assert {:ok, ["c"], rest} = V.next(restore(s, list), 1)
    assert {:ok, ~w(b a)} = V.all(restore(s, rest))

    V.zadd(s, 0, "z", [{1, "a"}, {2, "b"}, {2, "c"}, {3, "d"}])

    assert {:ok, [{"b", 2.0}], scores} =
             V.znext(s, 0, "z", order_by: :score, min_score: 2, max_score: 2, limit: 1)

    V.zrem(s, 0, "z", ["b"])
    assert {:ok, [{"c", 2.0}]} = V.all(restore(s, scores))
  end

  test "cursor inspection decodes score positions and preserves typed literals", %{s: s} do
    fields = {nil, true, {:utf8, "λ"}, {:f32, 1.25}, {:f64, :pos_inf}, Integer.pow(2, 100)}
    members = for i <- 1..2, do: {2.5, T.pack({fields, i})}
    V.zadd(s, 0, "scores", members)
    opts = [order_by: :score, encoding: :tuple, min_score: 1.5, match: {{fields, :"$7"}, :_}]
    assert {:ok, [[1]], rest} = V.znext(s, 0, "scores", [limit: 1] ++ opts)
    saved = V.cursor_to_binary(rest)
    resumed = V.cursor_from_binary(s, saved)
    assert V.cursor_inspect(resumed).position == {2.5, {fields, 1}}
    assert V.cursor_inspect(resumed).options === Map.new(opts)
    assert V.cursor_to_binary(resumed) == saved
    assert {:ok, [[2]]} = V.all(resumed)
  end

  test "packed cursor instructions distinguish bindings and wildcards from binaries", %{s: s} do
    pattern = {"$1", "_", :_, {:"$7", :"$7"}}
    cursor = V.sscan(s, 0, "s", encoding: :tuple, match: pattern)
    saved = V.cursor_to_binary(cursor)
    instructions = {3, {{2, "$1"}, {2, "_"}, {0}, {3, {{1, 7}, {1, 7}}}}}

    assert T.unpack(saved) ==
             {1, 2, {{1, 0}, {2, "s"}, {3, nil}, {10, 1}, {14, instructions}}}

    V.sadd(s, 0, "s", [
      T.pack({"$1", "_", 9, {1, 1}}),
      T.pack({"$1", "_", 9, {1, 2}}),
      T.pack({"$1", "other", 9, {3, 3}})
    ])

    restored = V.cursor_from_binary(s, saved)
    assert V.cursor_inspect(restored).options.match == pattern
    assert {:ok, [[1]]} = V.all(restored)
  end

  test "cursor decoding creates binding atoms only through $255", %{s: s} do
    decode = fn id ->
      saved = T.pack({1, 1, {{1, 0}, {3, nil}, {14, {1, id}}}})
      V.cursor_from_binary(s, saved) |> V.cursor_inspect() |> get_in([:options, :match])
    end

    assert Atom.to_string(decode.(0)) == "$0"
    assert Atom.to_string(decode.(255)) == "$255"
    assert decode.(256) == :"$256"
    assert_raise ArgumentError, fn -> decode.(0xFFFFFFFF) end
    assert_raise ArgumentError, fn -> String.to_existing_atom("$4294967295") end
  end

  test "score literals remain distinct from tagged doubles in members", %{s: s} do
    V.zadd(s, 0, "z", [{2.5, T.pack({{:f64, 2.5}})}])
    opts = [encoding: :tuple, order_by: :score, match_object: {{{:f64, 2.5}}, 2.5}]
    restored = restore(s, V.zscan(s, 0, "z", opts))
    assert V.cursor_inspect(restored).options === Map.new(opts)
    assert {:ok, [{{{:f64, 2.5}}, 2.5}]} = V.all(restored)
    bounds = [order_by: :score, from: {:inclusive, 2.5}, max_score: :pos_inf]
    assert V.cursor_inspect(restore(s, V.zscan(s, 0, "z", bounds))).options === Map.new(bounds)
  end

  test "schema 1 cursors ignore unknown field IDs and field order", %{s: s} do
    extension = {1000, {"extra", <<0, 255>>, 1}}
    saved = V.cursor_to_binary(V.scan(s, 2))
    assert saved == T.pack({1, 1, {{1, 2}, {3, nil}}})
    decoded = V.cursor_from_binary(s, T.pack({1, 1, {extension, {3, nil}, {1, 2}}}))
    assert V.cursor_to_binary(decoded) == saved
    assert V.cursor_to_binary(:done) == T.pack({1, 0, {}})
    assert :done = V.cursor_from_binary(s, T.pack({1, 0, {extension}}))
  end

  test "cursor decoder rejects incompatible schemas, malformed tuples and invalid fields", %{s: s} do
    assert_raise ArgumentError, ~r/unsupported cursor schema version/, fn ->
      V.cursor_from_binary(s, T.pack({2, 1, {}}))
    end

    db = {1, 0}
    start = {3, nil}

    for binary <- [
          <<>>,
          <<5>>,
          T.pack({1, 99, {}}),
          T.pack({1, 1, {db}}),
          T.pack({1, 1, {start}}),
          T.pack({1, 1, {db, start, db}}),
          T.pack({1, 1, {db, start, {9}}}),
          T.pack({1, 1, {db, start, {2, ""}}}),
          T.pack({1, 1, {db, start, {11, 2}}}),
          T.pack({1, 1, {db, start, {14, {1, -1}}}}),
          T.pack({1, 1, {db, start, {14, {4, "bad"}}}}),
          T.pack({1, 1, {db, {3, 0}}})
        ] do
      assert_raise ArgumentError, fn -> V.cursor_from_binary(s, binary) end
    end
  end

  test "construction is lazy and cursors keep the original bounds", %{s: s} do
    c = V.sscan(s, 0, "missing", prefix: "b", direction: :desc)
    V.sadd(s, 0, "missing", ~w(a b1 b2 b3 c))
    assert {:ok, ["b3"], rest} = V.next(c, 1)
    assert {:ok, ~w(b2 b1)} = V.all(rest, limit: 1)
    assert {:ok, ~w(b2 b1)} = V.all(rest, limit: :infinity)
    assert {:ok, ~w(b3 b2 b1)} = V.all(c, limit: 2)
    assert {:ok, []} = V.all(:done)
    V.set(s, 0, "missing", "now a string")
    assert {:error, _} = V.all(rest)
    assert {:error, _} = V.next(c, 2)
  end

  test "score order uses the member as a stable tie breaker", %{s: s} do
    V.zadd(s, 0, "z", [{100, "b"}, {100, "a"}, {50, "z"}, {200, "c"}])
    rows = [{"z", 50.0}, {"a", 100.0}, {"b", 100.0}, {"c", 200.0}]
    assert {:ok, ^rows} = V.all(V.zscan(s, 0, "z", order_by: :score), limit: 1)
    assert {:ok, [{"a", 100.0} | _]} = V.all(V.zscan(s, 0, "z", order_by: :member))

    for {direction, inclusive, exclusive} <- [
          {:asc, Enum.drop(rows, 1), [{"c", 200.0}]},
          {:desc, Enum.drop(Enum.reverse(rows), 1), [{"z", 50.0}]}
        ] do
      cursor =
        V.zscan(s, 0, "z", order_by: :score, direction: direction, from: {:inclusive, 100.0})

      assert {:ok, ^inclusive} = V.all(cursor, limit: 1)
      cursor = V.zscan(s, 0, "z", order_by: :score, direction: direction, from: {:exclusive, 100})
      assert {:ok, ^exclusive} = V.all(cursor, limit: :infinity)
    end

    cursor = V.zscan(s, 0, "z", order_by: :score, min_score: 100, max_score: 100)
    assert {:ok, [{"a", 100.0}], rest} = V.next(cursor, 1)
    V.zrem(s, 0, "z", ["a"])
    assert {:ok, [{"b", 100.0}], :done} = V.next(rest, 1)
  end

  test "score bounds intersect member patterns and prefixes before projection", %{s: s} do
    V.zadd(s, 0, "scores", [
      {99, T.pack({"uk", "low"})},
      {100, T.pack({"uk", "zoe"})},
      {150, "x"},
      {200, T.pack({"uk", "alice"})},
      {201, T.pack({"uk", "high"})}
    ])

    bounds = [encoding: :tuple, order_by: :score, min_score: 100.0, max_score: 200.0]
    c = V.zscan(s, 0, "scores", [match: {{"uk", :"$1"}, :"$2"}] ++ bounds)
    assert {:ok, [["zoe", 100.0]], rest} = V.next(c, 1)
    assert {:ok, [["alice", 200.0]]} = V.all(rest, limit: 1)
    c = V.zscan(s, 0, "scores", [prefix: {"uk"}, direction: :desc] ++ bounds)
    assert {:ok, [{{"uk", "alice"}, 200.0}, {{"uk", "zoe"}, 100.0}]} = V.all(c, limit: 1)
    c = V.zscan(s, 0, "scores", [match_object: {{"uk", :_}, 100.0}] ++ bounds)
    assert {:ok, [{{"uk", "zoe"}, 100.0}]} = V.all(c, limit: :infinity)
    assert {:ok, []} = V.all(V.zscan(s, 0, "scores", [from: {:exclusive, 200}] ++ bounds))

    assert {:ok, []} =
             V.all(V.zscan(s, 0, "scores", order_by: :score, min_score: 2, max_score: 1))

    assert_raise ArgumentError, fn -> V.zscan(s, 0, "scores", order_by: :other) end

    assert_raise ArgumentError, fn ->
      V.zscan(s, 0, "scores", order_by: :score, from: {:inclusive, "x"})
    end
  end

  test "score ranges seek to the prefix at both endpoints and filter intermediate scores", %{s: s} do
    V.zadd(s, 0, "z", [
      {10, "a"},
      {10, "uk"},
      {10, "us"},
      {15, "b"},
      {15, "uk1"},
      {15, "zz"},
      {20, "c"},
      {20, "uk2"},
      {20, "ul"}
    ])

    rows = [{"uk", 10.0}, {"uk1", 15.0}, {"uk2", 20.0}]
    bounds = [order_by: :score, min_score: 10, max_score: 20, prefix: "uk"]

    for direction <- [:asc, :desc] do
      cursor = V.zscan(s, 0, "z", [direction: direction] ++ bounds)
      [first | _] = expected = if direction == :asc, do: rows, else: Enum.reverse(rows)

      assert {:ok, [^first], _, _} =
               Vdr.TS.match_page(V.read_source(s), 0, cursor.query, nil, {1, 1})

      assert {:ok, ^expected, :done} = V.next(cursor, 3)
      assert {:ok, ^expected} = V.all(cursor, limit: 1)
    end
  end

  test "literal scores seek within a tuple prefix and preserve the cursor order", %{s: s} do
    for order <- [:member, :score], direction <- [:asc, :desc] do
      key = "#{order}:#{direction}"

      entries =
        for {score, id} <- [{1, 0}, {2, 1}, {2, 2}, {3, 3}], do: {score, T.pack({"uk", id})}

      V.zadd(s, 0, key, [{2, T.pack({"au", 1})}, {2, T.pack({"us", 2})} | entries])

      opts = [
        encoding: :tuple,
        order_by: order,
        direction: direction,
        match: {{"uk", :"$1"}, 2.0}
      ]

      [first, last] = if direction == :asc, do: [1, 2], else: [2, 1]
      assert {:ok, [[^first]], rest} = V.znext(s, 0, key, [limit: 1] ++ opts)
      member = {"uk", first}
      position = if order == :member, do: member, else: {2.0, member}
      assert V.cursor_inspect(rest).position == position
      V.zrem(s, 0, key, [T.pack(member)])
      assert {:ok, [[^last]], :done} = V.next(restore(s, rest), 1)
    end

    opts = [order_by: :score, match_object: {T.pack({"uk", 2}), 2.0}]
    assert {:ok, [_], :done} = V.znext(s, 0, "score:asc", [limit: 1] ++ opts)
    assert {:ok, []} = V.zall(s, 0, "score:asc", [min_score: 3] ++ opts)
    assert {:ok, []} = V.zall(s, 0, "score:asc", [max_score: 1] ++ opts)
  end

  test "score pages span index nodes in both directions", %{s: s} do
    entries = for i <- 1..3000, do: {rem(i, 5) - 2, <<i::16>>}
    V.zadd(s, 0, "z", entries)

    expected =
      for {score, member} <- Enum.sort(entries), score in -1..1, do: {member, score * 1.0}

    for direction <- [:asc, :desc] do
      c = V.zscan(s, 0, "z", order_by: :score, direction: direction, min_score: -1, max_score: 1)
      rows = if direction == :asc, do: expected, else: Enum.reverse(expected)
      assert {:ok, ^rows} = V.all(c, limit: 37)
      assert {:ok, ^rows} = V.all(c, limit: :infinity)
    end
  end

  test "the encoding controls both the starting point and the returned members", %{s: s} do
    terms = [{"a"}, {"b"}, {"c"}]
    packed = Enum.map(terms, &T.pack/1)
    key = T.pack({"sets", "1"})
    V.sadd(s, 0, key, packed)

    assert {:ok, [{"b"}, {"c"}]} =
             V.all(V.sscan(s, 0, key, encoding: :tuple, from: {:inclusive, {"b"}}))

    assert {:ok, [{"b"}, {"a"}]} =
             V.all(
               V.sscan(s, 0, key, encoding: :tuple, from: {:inclusive, {"b"}}, direction: :desc)
             )

    assert {:ok, [{"c"}]} = V.all(V.sscan(s, 0, key, encoding: :tuple, from: {:exclusive, {"b"}}))
    assert {:ok, ^packed} = V.all(V.sscan(s, 0, key, prefix: T.pack({})))
    assert {:ok, ^packed} = V.all(V.sscan(s, 0, key, match_object: :_, encoding: :binary))
    assert {:ok, ^terms} = V.all(V.sscan(s, 0, key, encoding: :tuple))
  end

  test "sparse matches resume on the last examined row, not the binding", %{s: s} do
    terms = for i <- 1..1600, do: {<<i::16>>, if(rem(i, 600) == 0, do: "yes", else: "no")}
    packed = Enum.map(terms, &T.pack/1)
    V.sadd(s, 0, "s", packed)
    V.rpush(s, 0, "l", packed)

    for opts <- [[encoding: :tuple, direction: :desc, match: {:"$1", "yes"}]],
        c <- [V.sscan(s, 0, "s", opts), V.lscan(s, 0, "l", opts)] do
      assert {:ok, [[<<1200::16>>]], rest} = V.next(c, 1)
      assert {:ok, [[<<600::16>>]]} = V.all(rest, limit: :infinity)

      for size <- [10, 512, 800, :infinity] do
        assert {:ok, [[<<1200::16>>], [<<600::16>>]]} = V.all(c, limit: size)
      end
    end

    assert {:ok, ^terms} = V.all(V.lscan(s, 0, "l", encoding: :tuple), limit: :infinity)
  end

  test "all propagates errors after successful pages", %{s: s} do
    V.rpush(s, 0, "l", [T.pack({"ok"}), <<255>>])
    cursor = V.lscan(s, 0, "l", encoding: :tuple)
    assert {:ok, [{"ok"}], _} = V.next(cursor, 1)
    assert {:error, :invalid_tuple} = V.all(cursor, limit: 1)
    assert {:error, :invalid_tuple} = V.all(cursor, limit: :infinity)
  end

  test "query validation does not require a live store" do
    assert_raise ArgumentError, fn -> V.sscan(:offline, 0, "s", match: :_, prefix: "a") end
    assert_raise ArgumentError, fn -> V.scan(:offline, 0, direction: :other) end
    assert_raise ArgumentError, fn -> V.scan(:offline, 0, search: []) end
    c = V.scan(:offline, 0)
    assert_raise ArgumentError, fn -> V.all(c, limit: 0) end
    assert {:error, :not_connected} = V.all(c)
  end

  test "scan filters must match the declared encoding at construction" do
    for opts <- [[prefix: {"uk"}], [encoding: :binary, prefix: {"uk"}]] do
      assert_raise ArgumentError, ~r/prefix.*:binary/, fn ->
        V.sscan(:offline, 0, "users", opts)
      end
    end

    for opts <- [
          [encoding: :tuple, prefix: "uk"],
          [encoding: :tuple, from: {:exclusive, "uk"}],
          [from: {:inclusive, {"uk"}}],
          [encoding: :binary, match: {"uk", :_}],
          [encoding: :tuple, match_object: "uk"],
          [encoding: :tuple, match: {"uk", {1.25}}],
          [encoding: :tuple, match: {{:uuid, "short"}}],
          [encoding: :tuple, match: {:"$bad"}],
          [encoding: {:binary, :tuple}],
          [unpack: true]
        ] do
      assert_raise ArgumentError, fn -> V.sscan(:offline, 0, "users", opts) end
    end

    assert_raise ArgumentError, fn -> V.scan(:offline, 0, prefix: {"uk"}) end
    assert_raise ArgumentError, fn -> V.lscan(:offline, 0, "l", match: {"uk"}) end
    assert_raise ArgumentError, fn -> V.zscan(:offline, 0, "z", match: {{"uk"}, :_}) end
    assert_raise ArgumentError, fn -> V.zscan(:offline, 0, "z", match: {:_, "100"}) end

    for opts <- [
          [encoding: :tuple],
          [encoding: {:binary, :tuple}, prefix: {"uk"}],
          [encoding: {:tuple, :binary}, from: {:inclusive, "uk"}],
          [encoding: {:tuple, :binary}, match: {{:_}, {"paid"}}],
          [encoding: {:binary, :tuple}, match_object: {"alice", "paid"}],
          [match: {"alice", "paid", :_}]
        ] do
      assert_raise ArgumentError, fn -> V.hscan(:offline, 0, "h", opts) end
    end
  end

  test "hash field and value encodings apply even without structural patterns", %{s: s} do
    field = T.pack({"alice", "001"})
    value = T.pack({"paid"})
    V.hset(s, 0, "orders", field, value)
    assert {:ok, [{^field, ^value}]} = V.all(V.hscan(s, 0, "orders"))

    for {f, expected_field} <- [binary: field, tuple: {"alice", "001"}],
        {v, expected_value} <- [binary: value, tuple: {"paid"}] do
      opts = [encoding: {f, v}]
      expected = {:ok, [{expected_field, expected_value}]}
      assert V.all(V.hscan(s, 0, "orders", opts)) == expected
      assert V.all(V.hscan(s, 0, "orders", [prefix: expected_field] ++ opts)) == expected
      assert V.all(V.hscan(s, 0, "orders", [match_object: {:_, :_}] ++ opts)) == expected

      assert V.all(V.hscan(s, 0, "orders", [match: {:"$2", :"$1"}] ++ opts)) ==
               {:ok, [[expected_value, expected_field]]}
    end
  end

  test "bounds intersect exclusive cursors and handle arbitrary bytes", %{s: s} do
    keys = ["", "a", "a\0", "b", <<254, 255>>, <<255>>, <<255, 0>>]
    for k <- keys, do: V.set(s, 0, k, "")
    assert {:ok, ^keys} = V.first(s, 0, 20, prefix: "")
    assert {:ok, [<<255, 0>>, <<255>>]} = V.last(s, 0, 20, prefix: <<255>>)
    assert {:ok, [<<254, 255>>]} = V.first(s, 0, 20, prefix: <<254, 255>>)
    assert {:ok, ["a", "a\0"]} = V.next(s, 0, "", 10, prefix: "a")
    assert {:ok, ["a\0", "a"]} = V.prev(s, 0, "b", 10, prefix: "a")
    assert {:ok, []} = V.next(s, 0, "b", 10, prefix: "a")
    assert {:ok, []} = V.prev(s, 0, "a", 10, min: {:excluded, "a"})
    assert {:ok, []} = V.first(s, 0, 10, min: {:included, "b"}, max: {:included, "a"})
    assert {:ok, ["a\0", "b"]} = V.first(s, 0, 10, min: {:excluded, "a"}, max: {:included, "b"})
    assert {:error, _} = V.first(s, 0, 1, prefix: "", min: :unbounded)
    assert {:error, _} = V.first(s, 0, 1, min: :bad)
  end

  test "all ordered reads use the same bounds directly, in transactions and in Lua", %{s: s} do
    keys = ["a", "b1", "b2", "b3", "c"]
    for k <- keys, do: V.set(s, 0, k, "")
    V.sadd(s, 0, "s", keys)
    V.hset(s, 0, "h", Enum.map(keys, &{&1, "v"}))
    V.zadd(s, 0, "z", Enum.map(keys, &{1, &1}))

    for {prefix, key} <- [{"", []}, {"h", ["h"]}, {"s", ["s"]}, {"z", ["z"]}],
        {op, cursor, expected} <- [
          {"first", [], ~w(b1 b2 b3)},
          {"last", [], ~w(b3 b2 b1)},
          {"next", ["b1"], ~w(b2 b3)},
          {"prev", ["b3"], ~w(b2 b1)}
        ] do
      name = String.to_existing_atom(prefix <> op)
      args = key ++ cursor ++ [10, [prefix: "b"]]

      rows =
        case prefix do
          "h" -> Enum.map(expected, &{&1, "v"})
          "z" -> Enum.map(expected, &{1.0, &1})
          _ -> expected
        end

      assert {:ok, ^rows} = apply(V, name, [s, 0 | args])
      assert {:ok, [ok: ^rows]} = V.read_tx(s, 0, [List.to_tuple([name | args])])
      params = Enum.map_join(key ++ cursor, "", &"'#{&1}',")
      lua = "return ts.#{name}(#{params}10, {prefix='b'})"
      assert {:ok, result} = V.read_tx(s, 0, lua)
      assert result == Enum.map(rows, fn x -> if is_tuple(x), do: Tuple.to_list(x), else: x end)
    end

    assert {:ok, ["b2"]} =
             V.read_tx(s, 0, "return ts.first(10,{min={'excluded','b1'},max={'included','b2'}})")
  end

  test "scans encode bounds and cursors and preserve tuple structure", %{s: s} do
    terms = [{"a"}, {"a", "1"}, {"a", "2"}, {"a\0"}, {"b"}]
    for t <- terms, do: V.set(s, 1, T.pack(t), "")
    keys = V.scan(s, 1, encoding: :tuple, prefix: {"a"})
    assert {:ok, [{"a"}, {"a", "1"}], rest} = V.next(keys, 2)
    assert {:ok, [{"a", "2"}], :done} = V.next(rest, 10)

    assert {:ok, [{"a", "1"}, {"a"}]} =
             V.all(
               V.scan(s, 1, encoding: :tuple, direction: :desc, from: {:exclusive, {"a", "2"}})
             )

    assert {:ok, [{"a", "2"}], _} =
             V.next(
               V.scan(s, 1, encoding: :tuple, direction: :desc, from: {:exclusive, {"a\0"}}),
               1
             )

    assert {:ok, [["1"], ["2"]]} = V.all(V.scan(s, 1, encoding: :tuple, match: {"a", :"$1"}))
    assert {:ok, [{"a"}]} = V.all(V.scan(s, 1, encoding: :tuple, match_object: {"a"}))
    assert {:ok, raw} = V.first(s, 1, 10, T.range({"a"}))
    assert Enum.map(raw, &T.unpack/1) == Enum.take(terms, 3)
  end

  test "nested patterns seek to the constant prefix and check repeated bindings", %{s: s} do
    a = {"uk", {"x", "1"}, "1"}
    b = {"uk", {"x", "2"}, "3"}
    V.sadd(s, 0, "s", [T.pack(a), T.pack(b), T.pack({"uk", {"y"}}) <> <<255>>])

    assert {:ok, [["1"]]} =
             V.all(V.sscan(s, 0, "s", encoding: :tuple, match: {"uk", {"x", :"$1"}, :"$1"}))

    assert {:ok, [^a, ^b]} =
             V.all(V.sscan(s, 0, "s", encoding: :tuple, match_object: {"uk", {"x", :_}, :_}))

    assert {:ok, [["1", "1"], ["3", "2"]]} =
             V.all(V.sscan(s, 0, "s", encoding: :tuple, match: {"uk", {"x", :"$2"}, :"$1"}))
  end

  test "hash and zset patterns match both components", %{s: s} do
    key = T.pack({"alice", "2"})
    V.hset(s, 0, "h", [{key, T.pack({"open", "2"})}])
    V.zadd(s, 0, "z", [{55, key}])

    assert {:ok, [["2"]]} =
             V.all(
               V.hscan(s, 0, "h",
                 encoding: {:tuple, :tuple},
                 match: {{"alice", :"$1"}, {"open", :"$1"}}
               )
             )

    assert {:ok, [[^key]]} =
             V.all(V.hscan(s, 0, "h", encoding: {:binary, :tuple}, match: {:"$1", {"open", :_}}))

    assert {:ok, [["2", 55.0]]} =
             V.all(V.zscan(s, 0, "z", encoding: :tuple, match: {{"alice", :"$1"}, :"$2"}))

    assert {:ok, [{{"alice", "2"}, 55.0}], :done} =
             V.next(V.zscan(s, 0, "z", encoding: :tuple), 1)

    assert {:error, _} = V.all(V.sscan(s, 0, "z", match: :_))
  end

  test "sparse matches cross pages without dropping or duplicating entries", %{s: s} do
    terms = for i <- 1..1100, do: {<<i::16>>, if(i > 1097, do: "yes", else: "no")}
    packed = Enum.map(terms, &T.pack/1)
    V.sadd(s, 0, "s", packed)
    V.rpush(s, 0, "l", packed ++ [List.last(packed)])
    assert {:ok, ^terms} = V.all(V.sscan(s, 0, "s", encoding: :tuple, match_object: :_))

    assert {:ok, [[<<1098::16>>], [<<1099::16>>]], _} =
             V.next(V.sscan(s, 0, "s", encoding: :tuple, match: {:"$1", "yes"}), 2)

    assert {:ok, [[<<1098::16>>], [<<1099::16>>], [<<1100::16>>], [<<1100::16>>]]} =
             V.all(V.lscan(s, 0, "l", encoding: :tuple, match: {:"$1", "yes"}))

    assert {:ok, []} = V.all(V.lscan(s, 0, "l", encoding: :tuple, from: {:exclusive, 1100}))

    assert {:ok, rows} =
             V.all(V.lscan(s, 0, "l", direction: :desc, from: {:exclusive, 3}, encoding: :tuple))

    assert rows == Enum.reverse(Enum.take(terms, 3))
  end

  test "sparse hash and tied score matches resume after the last examined row", %{s: s} do
    hits = [1, 512, 1025, 1026, 1100]

    fields =
      for i <- 1..1100 do
        flag = if i in hits, do: "yes", else: "no"
        {T.pack({<<i::16>>, flag}), flag}
      end

    V.hset(s, 0, "h", fields)
    V.zadd(s, 0, "z", Enum.map(fields, fn {key, _} -> {1, key} end))

    for direction <- [:asc, :desc] do
      hash =
        V.hscan(s, 0, "h",
          encoding: {:tuple, :binary},
          direction: direction,
          match: {{:"$1", :_}, "yes"}
        )

      zset =
        V.zscan(s, 0, "z",
          encoding: :tuple,
          order_by: :score,
          direction: direction,
          match: {{:"$1", "yes"}, 1.0}
        )

      ids = if direction == :asc, do: hits, else: Enum.reverse(hits)
      expected = Enum.map(ids, fn i -> [<<i::16>>] end)
      {first, tail} = Enum.split(expected, 3)

      for cursor <- [hash, zset] do
        assert {:ok, ^first, rest} = V.next(cursor, 3)
        assert {:ok, ^tail} = V.all(rest, limit: 1)
        assert {:ok, ^expected} = V.all(cursor, limit: :infinity)
      end
    end
  end

  test "native projection and variable equality agree with ETS", %{s: s} do
    fields = ["", "a", <<0, 0, 255>>, {}, {"x", {"y", <<0>>}}]
    terms = [{}, {"a"} | for(a <- fields, b <- fields, do: {a, b})]
    packed = Enum.sort(Enum.map(terms, &T.pack/1))
    V.sadd(s, 0, "s", packed)
    V.rpush(s, 0, "l", packed)
    rows = Enum.map(packed, &{T.unpack(&1)})

    for pattern <- [
          :_,
          :"$1",
          {},
          {"a"},
          {"a", :_},
          {"a", :"$7"},
          {:"$2", :"$2"},
          {:"$9", :"$1"},
          {<<0, 0, 255>>, :"$0"},
          {{}, :"$1"},
          {{"x", {:"$1", <<0>>}}, :_},
          {{"x", {"y", <<0>>}}, :"$1"}
        ],
        scan <- [&V.sscan(s, 0, "s", &1), &V.lscan(s, 0, "l", &1)] do
      bindings = :ets.match_spec_compile([{{pattern}, [], [:"$$"]}])
      objects = :ets.match_spec_compile([{{pattern}, [], [:"$_"]}])

      assert V.all(scan.(match: pattern, encoding: :tuple)) ==
               {:ok, :ets.match_spec_run(rows, bindings)}

      assert V.all(scan.(match_object: pattern, encoding: :tuple)) ==
               {:ok, Enum.map(:ets.match_spec_run(rows, objects), &elem(&1, 0))}
    end
  end

  test "hash and score bindings span columns and project complete rows", %{s: s} do
    key = T.pack({"a", <<0, 255>>})
    V.hset(s, 0, "h", [{key, <<0, 255>>}])
    V.zadd(s, 0, "z", [{2.0, key}])

    assert {:ok, [[<<0, 255>>]]} =
             V.all(V.hscan(s, 0, "h", encoding: {:tuple, :binary}, match: {{"a", :"$4"}, :"$4"}))

    assert {:ok, [[{{"a", <<0, 255>>}, <<0, 255>>}]]} =
             V.all(V.hscan(s, 0, "h", encoding: {:tuple, :binary}, match: :"$1"))

    assert {:ok, [[{"a", <<0, 255>>}]]} =
             V.all(V.zscan(s, 0, "z", encoding: :tuple, match: {:"$1", 2.0}))

    assert {:ok, []} = V.all(V.zscan(s, 0, "z", encoding: :tuple, match: {:"$1", 2}))

    assert {:ok, [{{"a", <<0, 255>>}, 2.0}]} =
             V.all(V.zscan(s, 0, "z", encoding: :tuple, match_object: :_))

    assert {:ok, [[key]]} == V.all(V.zscan(s, 0, "z", match: {:"$1", :_}))
  end

  test "malformed candidates return errors and limits stop before later pages", %{s: s} do
    V.rpush(s, 0, "l", List.duplicate(T.pack({"ok"}), 512) ++ [<<5, 1, 0, 255>>])
    assert {:ok, rows, rest} = V.next(V.lscan(s, 0, "l", encoding: :tuple, match: {:"$1"}), 512)
    assert rows == List.duplicate(["ok"], 512)
    assert {:error, :invalid_tuple} = V.all(rest)
    V.sadd(s, 0, "s", [<<255>>])

    assert {:error, :invalid_tuple} =
             V.all(V.sscan(s, 0, "s", encoding: :tuple, match_object: :_))
  end
end
