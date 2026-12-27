defmodule Vdr.LuaCursorTest do
  use ExUnit.Case, async: true
  alias Veidrodelis, as: V
  alias Vdr.Tuple, as: T

  setup do
    {:ok, store} = V.standalone_storage()
    %{s: store}
  end

  test "Lua projections preserve exact integers around the Lua and native limits", %{s: s} do
    small = Integer.pow(2, 53) - 1
    large = [small + 1, Integer.pow(2, 63) - 1, Integer.pow(2, 63), Integer.pow(2, 80)]
    {:ok, _} = V.sadd(s, 0, "s", Enum.map([small | large], &T.pack({1, &1})))
    {:ok, _} = V.rpush(s, 0, "l", [T.pack({1, 2, 3}), T.pack({4, 5, 6})])

    assert {:ok, [values, [[3, 1], [6, 4]]]} =
             V.read_tx(s, 0, """
             local a = ts.sscan("s", {encoding="tuple", match={{integer="1"}, ts.var(1)}})
             local b = ts.lscan("l", {encoding="tuple", match={ts.var(2), ts.any, ts.var(1)}})
             return {ts.all(a), ts.all(b)}
             """)

    assert values == [[small] | Enum.map(large, &[%{"integer" => to_string(&1)}])]
  end

  test "Lua and Elixir share the ordered tuple format", %{s: s} do
    term = {"", <<0, 255, 0>>, {{}, {"_", "$1"}}}
    packed = T.pack(term)
    V.set(s, 0, "data", packed)

    assert {:ok, ^packed} =
             V.read_tx(s, 0, """
             return ts.pack({"", string.char(0,255,0), {{}, {"_","$1"}}})
             """)

    assert {:ok, ["", <<0, 255, 0>>, [[], ["_", "$1"]]]} =
             V.read_tx(s, 0, "return ts.unpack(ts.get('data'))")

    assert {:ok, ""} = V.read_tx(s, 0, "return ts.pack({})")
    assert {:ok, []} = V.read_tx(s, 0, "return ts.unpack('')")
    assert {:ok, %{}} = V.read_tx(s, 0, "return {}")
  end

  test "typed fields round trip through both codecs and Lua result conversion", %{s: s} do
    row =
      {nil, false, true, -2, 0, {"utf8", "a", nil}, {:utf8, "λ"}, {:f32, -1.5}, {:f64, 3.25},
       {:uuid, :binary.copy("u", 16)}, {:versionstamp, :binary.copy("v", 12)}, Integer.pow(2, 64)}

    bytes = T.pack(row)
    V.set(s, 0, "typed", bytes)

    assert {:ok, ^bytes} =
             V.read_tx(s, 0, """
             return ts.pack({ts.null, false, true, -2, 0, {"utf8", "a", ts.null}, {utf8="λ"},
                             {f32=-1.5}, {f64=3.25}, {uuid=string.rep("u",16)},
                             {versionstamp=string.rep("v",12)}, {integer="18446744073709551616"}})
             """)

    assert {:ok, ^bytes} = V.read_tx(s, 0, "return ts.pack(ts.unpack(ts.get('typed')))")

    assert {:ok,
            [
              nil,
              false,
              true,
              -2,
              0,
              ["utf8", "a", nil],
              %{"utf8" => "λ"},
              %{"f32" => -1.5},
              %{"f64" => 3.25},
              %{"uuid" => _},
              %{"versionstamp" => _},
              %{"integer" => "18446744073709551616"}
            ]} =
             V.read_tx(s, 0, "return ts.unpack(ts.get('typed'))")
  end

  test "typed prefixes, literals and bindings distinguish tag widths and nested nulls", %{s: s} do
    prefix = {{nil, true}, -256, {:utf8, "x"}}
    row = Tuple.insert_at(prefix, 3, {:f32, 1.5})
    other = Tuple.insert_at(prefix, 3, {:f64, 1.5})
    V.sadd(s, 0, "s", Enum.map([row, other, {{}, -256, "x", nil}], &T.pack/1))
    assert {:ok, [^row, ^other]} = V.all(V.sscan(s, 0, "s", encoding: :tuple, prefix: prefix))
    pattern = Tuple.insert_at(prefix, 3, :"$1")

    assert {:ok, [[{:f32, 1.5}], [{:f64, 1.5}]]} =
             V.all(V.sscan(s, 0, "s", encoding: :tuple, match: pattern))

    assert {:ok, [^row]} = V.all(V.sscan(s, 0, "s", encoding: :tuple, match_object: row))

    assert {:ok, [[%{"f32" => 1.5}], [%{"f64" => 1.5}]]} =
             V.read_tx(s, 0, """
             return ts.all(ts.sscan('s', {encoding='tuple',
               match={{ts.null,true}, -256, {utf8='x'}, ts.var(1)}}))
             """)
  end

  test "invalid Lua scalar values raise badarg", %{s: s} do
    for value <- [
          "1.25",
          "2^53",
          "{f32=1e100}",
          "{f64='1'}",
          "{utf8=string.char(255)}",
          "{uuid='x'}",
          "{versionstamp='x'}",
          "{integer='1.5'}",
          "{bad=true}",
          "{f32=1,f64=2}",
          "{integer=string.rep('9',615)}"
        ] do
      assert {:error, reason} = V.read_tx(s, 0, "return ts.pack({#{value}})")
      assert inspect(reason) =~ "badarg"
    end
  end

  test "tuple prefixes exclude escaped zeros in reverse scans and matches", %{s: s} do
    terms = [{"a"}, {"a", "b"}, {"a\0", "c"}]
    packed = Enum.map(terms, &T.pack/1)
    V.sadd(s, 0, "s", packed)
    assert {:ok, ^packed} = V.all(V.sscan(s, 0, "s", prefix: T.pack({"a"})))
    cursor = V.sscan(s, 0, "s", encoding: :tuple, prefix: {"a"}, direction: :desc)
    assert {:ok, [{"a", "b"}], rest} = V.next(cursor, 1)
    assert {:ok, [{"a"}]} = V.all(rest)

    assert {:ok, [[["a", "b"], ["a"]], [["b"]]]} =
             V.read_tx(s, 0, """
             local p = ts.sscan('s', {encoding='tuple', prefix={'a'}, direction='desc'})
             local m = ts.sscan('s', {encoding='tuple', match={'a', ts.var(1)}})
             return {ts.all(p), ts.all(m)}
             """)
  end

  test "lazy immutable cursors run under the current write transaction", %{s: s} do
    assert {:ok, [[["uk", "bob"]], [["uk", "alice"]], [["uk", "bob"], ["uk", "alice"]], true, []]} =
             V.write_tx(s, 2, """
             local opts = {encoding='tuple', prefix={'uk'}, direction='desc'}
             local c = ts.sscan('users', opts)
             opts.prefix[1] = 'us'
             ts.sadd('users', {ts.pack({'uk','alice'}), ts.pack({'uk','bob'}), ts.pack({'us','joe'})})
             local first, rest = ts.next(c, 1)
             local last, done = ts.next(rest, 1)
             return {first, last, ts.all(c, {limit=1}), done == nil, ts.all(done)}
             """)

    assert {:ok, [{"uk", "alice"}, {"uk", "bob"}]} =
             V.all(V.sscan(s, 2, "users", encoding: :tuple, prefix: {"uk"}))
  end

  test "database cursors and legacy binary next coexist", %{s: s} do
    for k <- ~w(a b1 b2 c), do: V.set(s, 0, k, "v")

    assert {:ok, [["b1"], ["b2"], ["b1", "b2"], ["b1", "a"], []]} =
             V.read_tx(s, 0, """
             local page, rest = ts.next(ts.scan({prefix="b"}), 1)
             local before = ts.scan({direction="desc", from={"exclusive","b2"}})
             return {page, ts.all(rest), ts.next("a", 9, {prefix="b"}), ts.all(before), ts.all(ts.scan({prefix="d"}))}
             """)
  end

  test "hash patterns bind across fields and values without reserving literal strings", %{s: s} do
    V.hset(s, 0, "h", [
      {T.pack({"_", {"$1", "a"}}), T.pack({"paid", "a"})},
      {T.pack({"_", {"$1", "b"}}), T.pack({"pending", "z"})}
    ])

    script = """
    local field = {"_", {"$1", ts.var(2)}}
    local c = ts.hscan('h', {encoding={'tuple','tuple'}, match={field, {ts.var(1),ts.var(2)}}})
    local d = ts.hscan('h', {encoding={'tuple','tuple'}, match_object={ts.any, {"paid",ts.any}}})
    return {ts.all(c), ts.all(d)}
    """

    {:ok, compiled} = V.lua_load(s, script)

    assert {:ok, [[["paid", "a"]], [[["_", ["$1", "a"]], ["paid", "a"]]]]} =
             V.read_tx(s, 0, compiled)

    assert {:ok, [["paid", "a"]]} =
             V.all(
               V.hscan(s, 0, "h",
                 encoding: {:tuple, :tuple},
                 match: {{"_", {"$1", :"$2"}}, {:"$1", :"$2"}}
               )
             )
  end

  test "score cursors resume within ties and return member before score", %{s: s} do
    V.zadd(s, 0, "scores", [
      {100, T.pack({"uk", "a"})},
      {200, T.pack({"uk", "b"})},
      {200, T.pack({"uk", "c"})},
      {150, T.pack({"us", "d"})},
      {300, T.pack({"uk", "e"})}
    ])

    assert {:ok, [[["c", 200]], [["b", 200], ["a", 100]], [[["uk", "a"], 100]]]} =
             V.read_tx(s, 0, """
             local c = ts.zscan("scores", {encoding="tuple", order_by="score", direction="desc",
               min_score=100, max_score=200, match={{"uk",ts.var(1)},ts.var(2)}})
             local head, rest = ts.next(c, 1)
             local low = ts.zscan("scores", {encoding="tuple", order_by="score", direction="desc",
               from={"inclusive",100}})
             return {head, ts.all(rest, {limit=1}), ts.all(low,{limit="infinity"})}
             """)
  end

  test "literal scores bound Lua scans within a member prefix", %{s: s} do
    V.zadd(s, 0, "z", [
      {2, T.pack({"uk", 1})},
      {2, T.pack({"us", 2})},
      {3, T.pack({"uk", 3})}
    ])

    assert {:ok, [[[1]], true]} =
             V.read_tx(s, 0, """
             local c = ts.zscan("z", {encoding="tuple", match={{"uk",ts.var(1)},2}})
             local rows, rest = ts.next(c, 1)
             return {rows, rest == nil}
             """)
  end

  test "lists preserve duplicates and positions across sparse match pages", %{s: s} do
    V.rpush(s, 0, "l", ["a", "a"] ++ List.duplicate("b", 600) ++ ["a"])

    assert {:ok, [[[]], [[], []], ["a", "a"]]} =
             V.read_tx(s, 0, """
             local first, rest = ts.next(ts.lscan('l', {match='a', direction='desc'}), 1)
             local before = ts.lscan('l', {from={'exclusive', 2}, direction='desc'})
             return {first, ts.all(rest, {limit=10}), ts.all(before)}
             """)
  end

  test "invalid tuples, options and cursors fail without poisoning the VM", %{s: s} do
    for script <- [
          "return ts.pack({x='a'})",
          "return ts.pack({1.5})",
          "return ts.unpack(string.char(5))",
          "local t={}; t[1]=t; return ts.pack(t)",
          "ts.sscan('s',{prefix={'uk'}})",
          "ts.scan({encoding='tuple',prefix='uk'})",
          "ts.hscan('h',{encoding={'tuple','binary'},match={ts.any,{'x'}}})",
          "ts.zscan('z',{min_score=1})",
          "ts.lscan('l',{prefix='s'})",
          "ts.scan({match=ts.any, prefix='a'})",
          "ts.scan({search={}})",
          "ts.scan({unpack=true})",
          "ts.var(-1)",
          "ts.next(ts.scan(),0)",
          "ts.all(ts.scan(),{limit=0})",
          "ts.all(ts.any)"
        ] do
      assert {:error, _} = V.read_tx(s, 0, script), script
    end

    assert {:ok, []} = V.read_tx(s, 0, "return ts.all(ts.scan())")
  end
end
