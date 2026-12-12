defmodule Veidrodelis.StandaloneCommandsTest do
  use ExUnit.Case, async: true
  alias Veidrodelis, as: V

  # Run each sequence on independent stores. Later commands depend on earlier writes.
  defp check(commands) do
    {:ok, direct} = V.standalone_storage()
    {:ok, batch} = V.standalone_storage()
    {:ok, lua} = V.standalone_storage()

    tuples = Enum.map(commands, &elem(&1, 0))
    expected = Enum.map(commands, &{:ok, elem(&1, 2)})
    assert V.write_tx(batch, 0, tuples) == {:ok, expected}

    for {cmd, script, result} <- commands do
      [op | args] = Tuple.to_list(cmd)
      prefix = if op == :flushall, do: [direct], else: [direct, 0]
      assert apply(V, op, prefix ++ args) == {:ok, result}, inspect(cmd)
      assert V.write_tx(lua, 0, "return ts." <> script) == {:ok, lua_result(result)}, script
    end

    [direct, batch, lua]
  end

  defp lua_result(items) when is_list(items) do
    Enum.map(items, fn
      nil -> false
      {member, score} -> [member, score]
      value -> value
    end)
  end

  defp lua_result(value), do: value

  test "conditional string writes, returned values and deletes" do
    stores =
      check([
        {{:mset, [{"a", "1"}, {"b", "2"}]}, "mset({{'a','1'},{'b','2'}})", true},
        {{:msetnx, [{"c", "3"}, {"a", "4"}]}, "msetnx({{'c','3'},{'a','4'}})", false},
        {{:msetnx, [{"c", "3"}]}, "msetnx({{'c','3'}})", true},
        {{:msetex, [{"d", "4"}]}, "msetex({{'d','4'}})", true},
        {{:decr, "a"}, "decr('a')", 0},
        {{:decrby, "a", 3}, "decrby('a',3)", -3},
        {{:getset, "a", "hi"}, "getset('a','hi')", "-3"},
        {{:append, "a", "!"}, "append('a','!')", 3},
        {{:setrange, "a", 4, "z"}, "setrange('a',4,'z')", 5},
        {{:getdel, "a"}, "getdel('a')", "hi!\0z"},
        {{:getdel, "a"}, "getdel('a')", nil},
        {{:del, ["b", "c", "b"]}, "del({'b','c','b'})", 2},
        {{:unlink, "d"}, "unlink('d')", 1}
      ])

    for store <- stores, do: assert(V.first(store, 0, 10) == {:ok, []})
  end

  test "bit writes return previous bits, field results and destination sizes" do
    writes = [
      {false, true, 4, 0, 7, "WRAP"},
      {true, true, 4, 0, 1, "FAIL"},
      {true, true, 4, 0, 1, "WRAP"}
    ]

    check([
      {{:setbit, "k", 0, 1}, "setbit('k',0,1)", 0},
      {{:setbit, "k", 0, 1}, "setbit('k',0,1)", 1},
      {{:bitop, :not, "d", ["k"]}, "bitop('NOT','d',{'k'})", 1},
      {{:getdel, "d"}, "getdel('d')", <<127>>},
      {{:bitfield, "f", writes},
       "bitfield('f',{{false,true,4,0,7,'WRAP'},{true,true,4,0,1,'FAIL'},{true,true,4,0,1,'WRAP'}})",
       [0, nil, -8]},
      {{:getdel, "f"}, "getdel('f')", <<128>>}
    ])
  end

  test "copy, rename and move honor destination conditions" do
    stores =
      check([
        {{:set, "a", "1"}, "set('a','1')", true},
        {{:copy, "a", "b"}, "copy('a','b')", true},
        {{:copy, "a", "b"}, "copy('a','b')", false},
        {{:renamenx, "b", "a"}, "renamenx('b','a')", false},
        {{:renamenx, "b", "c"}, "renamenx('b','c')", true},
        {{:rename, "c", "b"}, "rename('c','b')", true},
        {{:copy, "a", "b", true, 1}, "copy('a','b',true,1)", true},
        {{:set, "b", "2"}, "set('b','2')", true},
        {{:move, "b", 1}, "move('b',1)", false},
        {{:move_key, "b", 1, true}, "move_key('b',1,true)", true},
        {{:swapdb, 1}, "swapdb(1)", true}
      ])

    for s <- stores do
      assert {:ok, "2"} = V.get(s, 0, "b")
      assert {:ok, "1"} = V.get(s, 1, "a")
      assert {:ok, nil} = V.get(s, 0, "a")
    end
  end

  test "flush operations respect database scope" do
    stores =
      check([
        {{:set, "a", "v"}, "set('a','v')", true},
        {{:copy, "a", "b", false, 2}, "copy('a','b',false,2)", true},
        {{:flushdb}, "flushdb()", true},
        {{:swapdb, 2}, "swapdb(2)", true},
        {{:getdel, "b"}, "getdel('b')", "v"},
        {{:set, "a", "v"}, "set('a','v')", true},
        {{:copy, "a", "b", false, 2}, "copy('a','b',false,2)", true},
        {{:flushall}, "flushall()", true}
      ])

    for s <- stores, db <- [0, 2], do: assert(V.first(s, db, 10) == {:ok, []})
  end

  test "a staging database can be published and cleared in one transaction" do
    {:ok, s} = V.standalone_storage()
    assert {:ok, true} = V.set(s, 0, "counter", "old")

    assert {:ok, [ok: true, ok: 4, ok: 5, ok: 1, ok: 7]} =
             V.write_tx(s, 1, [
               {:setnx, "counter", "1"},
               {:incrby, "counter", 3},
               {:incr, "counter"},
               {:hset, "counts", "total", "5"},
               {:hincrby, "counts", "total", 2}
             ])

    assert {:ok, [ok: true, ok: true]} = V.write_tx(s, 1, [{:swapdb, 0}, {:flushdb}])

    assert {:ok, [ok: "5", ok: "7"]} =
             V.read_tx(s, 0, [{:get, "counter"}, {:hget, "counts", "total"}])

    assert {:ok, []} = V.first(s, 1, 10)
    assert {:ok, [ok: true]} = V.write_tx(s, 2, [{:swapdb, 0, 1}])
    assert {:ok, "5"} = V.get(s, 1, "counter")
  end

  test "hash conditionals apply to the entire field list" do
    check([
      {{:hsetex, "h", :xx, [{"a", "1"}]}, "hsetex('h','xx',{{'a','1'}})", false},
      {{:hsetnx, "h", "a", "2"}, "hsetnx('h','a','2')", true},
      {{:hsetnx, "h", "a", "3"}, "hsetnx('h','a','3')", false},
      {{:hsetex, "h", :nx, [{"b", "1"}, {"a", "0"}]}, "hsetex('h','nx',{{'b','1'},{'a','0'}})",
       false},
      {{:hmset, "h", [{"b", "4"}, {"c", "5"}]}, "hmset('h',{{'b','4'},{'c','5'}})", 2},
      {{:hset, "h", [{"b", "3"}, {"d", "4"}]}, "hset('h',{{'b','3'},{'d','4'}})", 1},
      {{:hsetex, "h", :xx, [{"d", "6"}]}, "hsetex('h','xx',{{'d','6'}})", true},
      {{:hincrbyfloat, "h", "a", 0.5}, "hincrbyfloat('h','a',0.5)", 2.5},
      {{:hgetdel, "h", ["a", "a", "b", "d"]}, "hgetdel('h',{'a','a','b','d'})",
       ["2.5", nil, "3", "6"]}
    ])
  end

  test "set stores return cardinalities and support overlapping keys" do
    stores =
      check([
        {{:sadd, "a", ["1", "2", "3"]}, "sadd('a',{'1','2','3'})", 3},
        {{:sadd, "b", ["2"]}, "sadd('b',{'2'})", 1},
        {{:smove, "a", "b", "1"}, "smove('a','b','1')", true},
        {{:smove, "a", "b", "1"}, "smove('a','b','1')", false},
        {{:sunionstore, "u", ["a", "b"]}, "sunionstore('u',{'a','b'})", 3},
        {{:sinterstore, "i", ["a", "b"]}, "sinterstore('i',{'a','b'})", 1},
        {{:sdiffstore, "a", ["a", "b"]}, "sdiffstore('a',{'a','b'})", 1}
      ])

    for s <- stores, do: assert(V.smembers(s, 0, "a") == {:ok, ["3"]})
  end

  test "list moves, edits and counted pops return values in removal order" do
    check([
      {{:lpushx, "a", ["x"]}, "lpushx('a',{'x'})", 0},
      {{:rpush, "a", ["1", "2"]}, "rpush('a',{'1','2'})", 2},
      {{:lpushx, "a", ["0"]}, "lpushx('a',{'0'})", 3},
      {{:rpushx, "a", ["3"]}, "rpushx('a',{'3'})", 4},
      {{:linsert, "a", :after, "x", "y"}, "linsert('a','after','x','y')", -1},
      {{:linsert, "a", :before, "1", "2"}, "linsert('a','before','1','2')", 5},
      {{:lrem, "a", -1, "2"}, "lrem('a',-1,'2')", 1},
      {{:lset, "a", -1, "4"}, "lset('a',-1,'4')", true},
      {{:ltrim, "a", 1, -1}, "ltrim('a',1,-1)", true},
      {{:lmove, "a", "b", :left, :right}, "lmove('a','b','left','right')", "2"},
      {{:rpoplpush, "a", "b"}, "rpoplpush('a','b')", "4"},
      {{:lpop_count, "a", 5}, "lpop_count('a',5)", ["1"]},
      {{:rpop_count, "b", 2}, "rpop_count('b',2)", ["2", "4"]},
      {{:lpush, "a", ["1", "2", "3", "4"]}, "lpush('a',{'1','2','3','4'})", 4},
      {{:lpop, "a", 2}, "lpop('a',2)", ["4", "3"]},
      {{:rpop, "a", 2}, "rpop('a',2)", ["1", "2"]}
    ])
  end

  test "sorted set score conditions, increments and pops" do
    check([
      {{:zadd, "z", [{1, "a"}, {2, "b"}, {3, "c"}]}, "zadd('z',{{1,'a'},{2,'b'},{3,'c'}})", 3},
      {{:zadd, "z", [{4, "a"}], [:nx, :incr]}, "zadd('z',{{4,'a'}},{'nx','incr'})", nil},
      {{:zadd, "z", [{4, "a"}], [:xx, :gt, :ch]}, "zadd('z',{{4,'a'}},{'xx','gt','ch'})", 1},
      {{:zadd, "z", [{1, "b"}], [:incr]}, "zadd('z',{{1,'b'}},{'incr'})", 3.0},
      {{:zincrby, "z", -1.5, "c"}, "zincrby('z',-1.5,'c')", 1.5},
      {{:zpopmax, "z", 2}, "zpopmax('z',2)", [{"a", 4.0}, {"b", 3.0}]},
      {{:zpopmin, "z"}, "zpopmin('z')", [{"c", 1.5}]}
    ])
  end

  test "sorted set store operations, weights and range bounds" do
    stores =
      check([
        {{:zadd, "a", [{1, "a"}, {2, "b"}, {3, "c"}]}, "zadd('a',{{1,'a'},{2,'b'},{3,'c'}})", 3},
        {{:zadd, "b", [{4, "a"}, {2, "d"}]}, "zadd('b',{{4,'a'},{2,'d'}})", 2},
        {{:zunionstore, "u", ["a", "b"], [2, 3], :max}, "zunionstore('u',{'a','b'},{2,3},'max')",
         4},
        {{:zinterstore, "i", ["a", "b"]}, "zinterstore('i',{'a','b'})", 1},
        {{:zdiffstore, "d", ["a", "b"]}, "zdiffstore('d',{'a','b'})", 2},
        {{:zrangestore, "r", "u", 12, 4, [:byscore, :rev, :limit, 0, 2]},
         "zrangestore('r','u',12,4,{'byscore','rev','limit',0,2})", 2},
        {{:zremrangebyrank, "d", 0, -1}, "zremrangebyrank('d',0,-1)", 2},
        {{:zremrangebyscore, "a", {:excluded, 1}, 3}, "zremrangebyscore('a',{'excluded',1},3)",
         2},
        {{:zremrangebylex, "b", :unbounded, {:included, "a"}},
         "zremrangebylex('b','unbounded',{'included','a'})", 1}
      ])

    for s <- stores do
      assert {:ok, 12.0} = V.zscore(s, 0, "r", "a")
      assert {:ok, 5.0} = V.zscore(s, 0, "i", "a")
    end
  end

  test "invalid writes preserve sources and read transactions reject mutations" do
    {:ok, s} = V.standalone_storage()
    V.set(s, 0, "k", "v")
    V.sadd(s, 0, "s", ["m"])
    V.rpush(s, 0, "l", ["a"])
    assert {:error, _} = V.smove(s, 0, "s", "k", "m")
    assert {:error, _} = V.lmove(s, 0, "l", "k", :left, :right)
    assert {:error, _} = V.lset(s, 0, "l", 2, "x")
    assert {:error, _} = V.read_tx(s, 0, "ts.flushall()")

    assert {:ok, [{:error, _}, {:error, _}, {:error, _}]} =
             V.write_tx(s, 0, [
               {:persist, "k"},
               {:pexpireat, "k", 0},
               {:msetex, [{"k", "new"}], 100}
             ])

    assert {:ok, "v"} = V.get(s, 0, "k")
    assert {:ok, ["m"]} = V.smembers(s, 0, "s")
    assert {:ok, ["a"]} = V.lrange(s, 0, "l", 0, -1)
  end
end
