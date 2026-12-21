defmodule Vdr.LuaCursorTest do
  use ExUnit.Case, async: true
  alias Veidrodelis, as: V
  alias Vdr.Tuple, as: T

  setup do
    {:ok, store} = V.standalone_storage()
    %{s: store}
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
          "return ts.pack({1})",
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
