defmodule Vdr.TS.RocksDB.LargeMutationsTest do
  use ExUnit.Case, parameterize: [%{engine: :memory}, %{engine: :rocksdb}]
  alias Veidrodelis, as: V
  alias Vdr.TS
  @moduletag :tmp_dir
  @moduletag timeout: :infinity
  @size 16640
  @padding :binary.copy("x", 4092)

  setup %{engine: engine, tmp_dir: path} = context do
    config =
      if engine == :memory, do: :memory, else: {:rocksdb, path: path, cache_mb: 8, buffer_mb: 8}

    opts = if context[:large_lua], do: [lua_memory_limit: 192 * 1024 * 1024], else: []
    {:ok, {Vdr.Store, ts} = s} = V.standalone_storage([storage: config] ++ opts)
    %{ts: ts, s: s}
  end

  defp member(i), do: <<i::32, @padding::binary>>

  test "rename and move honor missing sources, identical keys and destination conditions", %{
    s: s,
    ts: ts
  } do
    assert {:ok, true} = V.set(s, 0, "a", "source")
    assert {:ok, true} = V.set(s, 0, "b", "destination")
    assert {:ok, true} = V.rename(s, 0, "a", "a")
    assert {:ok, false} = V.renamenx(s, 0, "a", "a")
    assert {:ok, false} = V.renamenx(s, 0, "a", "b")
    assert {:ok, "destination"} = V.get(s, 0, "b")
    assert {:ok, false} = V.move(s, 0, "missing", 1)
    assert {:error, _} = V.move_key(s, 0, "a", 0, true)
    assert {:error, _} = V.rename(s, 0, "missing", "a")
    assert {:error, _} = V.write_tx(s, 0, "return ts.renamenx('missing','b')")

    assert {:ok, [{:ok, true}, {:error, _}, {:ok, true}]} =
             V.write_tx(s, 0, [
               {:rename, "a", "b"},
               {:rename, "a", "b"},
               {:move, "b", 1}
             ])

    assert {:ok, nil} = V.get(s, 0, "b")
    assert {:ok, "source"} = V.get(s, 1, "b")
    TS.destroy(ts)
  end

  defp fill(ts, kind) do
    for base <- 0..(@size - 1)//256 do
      rows = for i <- base..(base + 255), do: member(i)

      cmd =
        case kind do
          :hash ->
            {:hmset, "h", Enum.map(rows, fn <<i::32, _::binary>> = m -> {<<i::32>>, m} end)}

          :set ->
            {:sadd, "s", rows}

          :list ->
            {:rpush, "l", rows}

          :zset ->
            {:zadd, "z", Enum.map(rows, fn <<i::32, _::binary>> = m -> {i * 1.0, m} end), []}
        end

      assert [{:ok, _}] = TS.tx(ts, [{0, cmd}])
    end
  end

  test "last field deletion removes the hash and a later write can change its type", %{
    s: s,
    ts: ts
  } do
    assert {:ok, [ok: 1, ok: 1, ok: 1, ok: 1, ok: true]} =
             V.write_tx(s, 0, [
               {:hset, "h", "", "x"},
               {:hset, "h", "a", "y"},
               {:hdel, "h", ["", ""]},
               {:hdel, "h", ["a"]},
               {:set, "h", "string"}
             ])

    assert {:ok, "string"} = V.get(s, 0, "h")

    assert [{:ok, _}, {:ok, _}] =
             TS.tx(ts, [{1, {:hset, "h", "a", "v"}}, {1, {:hdel, "h", ["a"]}}])

    assert {:ok, []} = V.all(s, 1, [])
    TS.destroy(ts)
  end

  @tag :scale
  test "65 MiB hash: mixed batches, Lua, buffered writes and replication", %{s: s, ts: ts} do
    fill(ts, :hash)
    first = member(0)

    assert {:ok, [ok: true, ok: [^first, nil], ok: 1]} =
             V.write_tx(s, 0, [
               {:set, "flag", "yes"},
               {:hgetdel, "h", [<<0::32>>, <<0::32>>]},
               {:hdel, "h", [<<1::32>>, <<1::32>>]}
             ])

    assert {:ok, "yes"} = V.get(s, 0, "flag")
    assert {:ok, 1} = V.write_tx(s, 0, "return ts.hdel('h',{string.char(0,0,0,2)})")
    assert {:ok, t} = V.write_async(s, 0, {:hdel, "h", [<<3::32>>]})
    assert :ok = V.await(t)
    assert {:ok, 1} = V.result(t)
    assert [{:ok, _}] = TS.tx(ts, [{0, {:hdel, "h", [<<4::32>>]}}])

    assert {:ok, [ok: 1, ok: 2]} =
             V.write_tx(s, 0, [{:hdel, "h", [<<5::32>>]}, {:hincrby, "h", "count", 2}])

    assert V.hlen(s, 0, "h") == {:ok, @size - 5}
    for i <- 0..5, do: assert(V.hget(s, 0, "h", <<i::32>>) == {:ok, nil})
    assert V.hget(s, 0, "h", <<6::32>>) == {:ok, member(6)}
    TS.destroy(ts)
  end

  @tag :scale
  test "65 MiB collections: Lua reads pending moves and mixed writes preserve untouched rows", %{
    s: s,
    ts: ts
  } do
    for kind <- [:set, :list, :zset], do: fill(ts, kind)
    n = @size
    next = n + 1
    first = member(0)

    assert {:ok, [^next, "head", ^first, true, 1, false, ^n, 1, 1.5, [["low", -1]]]} =
             V.write_tx(s, 0, """
             local len = ts.lpush('l', {'head'})
             local head = ts.lmove('l', 'queue', 'left', 'right')
             local first = ts.lrange('l', 0, 0)[1]
             local moved = ts.smove('s', 'dest', first)
             local added = ts.sadd('s', {head, head})
             local present = ts.sismember('s', first)
             local size = ts.scard('s')
             local inserted = ts.zadd('z', {{-1,'low'}})
             ts.zincrby('z', 1.5, first)
             return {len,head,first,moved,added,present,size,inserted,ts.zscore('z',first),ts.zpopmin('z',1)}
             """)

    assert {:ok, [ok: 3, ok: 1, ok: [^first], ok: 2, ok: 1, ok: ^n]} =
             V.write_tx(s, 0, [
               {:incrby, "counter", 3},
               {:srem, "s", ["head"]},
               {:lpop, "l", 1},
               {:hincrby, "h", "x", 2},
               {:zrem, "z", [first]},
               {:rpush, "l", ["tail"]}
             ])

    assert {:ok, "3"} = V.get(s, 0, "counter")
    assert {:ok, "2"} = V.hget(s, 0, "h", "x")
    assert {:ok, true} = V.sismember(s, 0, "dest", first)
    assert {:ok, false} = V.sismember(s, 0, "s", "head")
    assert {:ok, ["head"]} = V.lrange(s, 0, "queue", 0, -1)
    assert {:ok, ["tail"]} = V.lrange(s, 0, "l", -1, -1)
    assert V.lrange(s, 0, "l", 0, 0) == {:ok, [member(1)]}
    assert V.zscore(s, 0, "z", member(1)) == {:ok, 1.0}
    assert {:ok, nil} = V.zscore(s, 0, "z", first)
    assert V.scard(s, 0, "s") == {:ok, n - 1}
    assert V.zcard(s, 0, "z") == {:ok, n - 1}

    assert {:ok, [["tail"], ^n, 1, true]} =
             V.write_tx(s, 0, """
             local rows = ts.rpop('l', 1)
             local len = ts.lpushx('l', rows)
             ts.sadd('small', rows)
             assert(ts.smembers('small')[1] == rows[1])
             local added = ts.sadd('s', rows)
             return {rows, len, added, ts.sismember('s', rows[1])}
             """)

    assert {:ok, ["tail"]} = V.lrange(s, 0, "l", 0, 0)
    TS.destroy(ts)
  end

  test "a whole-key read after a pending mutation sees the new contents", %{s: s, ts: ts} do
    assert {:ok, ["a", "b"]} =
             V.write_tx(s, 0, """
             ts.sadd('s', {'a'})
             ts.sadd('s', {'b'})
             return ts.smembers('s')
             """)

    assert {:ok, ["a", "b"]} = V.smembers(s, 0, "s")
    TS.destroy(ts)
  end

  @tag :scale
  test "65 MiB hash: rename and move preserve pending field changes and destination conditions",
       %{s: s, ts: ts} do
    fill(ts, :hash)
    assert {:ok, true} = V.set(s, 0, "taken", "keep")
    assert {:ok, true} = V.set(s, 1, "renamed", "old")
    assert {:ok, false} = V.renamenx(s, 0, "h", "taken")
    assert {:ok, "keep"} = V.get(s, 0, "taken")
    assert {:error, _} = V.rename(s, 0, "missing", "h")
    assert {:error, _} = V.move(s, 0, "h", 0)

    assert {:ok, [ok: 1, ok: true, ok: false, ok: 1]} =
             V.write_tx(s, 0, [
               {:hincrby, "h", "count", 1},
               {:renamenx, "h", "renamed"},
               {:move_key, "renamed", 1},
               {:incr, "counter"}
             ])

    assert {:ok, "old"} = V.get(s, 1, "renamed")
    assert {:ok, "1"} = V.hget(s, 0, "renamed", "count")
    assert {:ok, true} = V.move(s, 0, "renamed", 1, true)
    assert {:ok, 0} = V.hlen(s, 0, "h")
    assert {:ok, 0} = V.hlen(s, 0, "renamed")
    assert V.hlen(s, 1, "renamed") == {:ok, @size + 1}
    assert V.hget(s, 1, "renamed", <<0::32>>) == {:ok, member(0)}
    assert {:ok, "1"} = V.hget(s, 1, "renamed", "count")
    TS.destroy(ts)
  end

  @tag :scale
  test "65 MiB set and list: Lua replaces a collection, moves it and reuses the source", %{
    s: s,
    ts: ts
  } do
    fill(ts, :set)
    fill(ts, :list)

    assert {:ok, [false, true, true, 1, true]} =
             V.write_tx(s, 0, """
             local blocked=ts.renamenx('l','s')
             local renamed=ts.rename('l','s')
             local moved=ts.move_key('s',2)
             local added=ts.sadd('s',{'new'})
             ts.swapdb(2)
             return {blocked,renamed,moved,added,ts.rename('s','list')}
             """)

    assert V.llen(s, 0, "list") == {:ok, @size}
    assert V.lrange(s, 0, "list", -1, -1) == {:ok, [member(@size - 1)]}
    assert {:ok, ["new"]} = V.smembers(s, 2, "s")
    assert {:ok, 0} = V.llen(s, 2, "l")
    assert {:ok, true} = V.renamenx(s, 0, "list", "l")
    assert V.lrange(s, 0, "l", 0, 0) == {:ok, [member(0)]}
    TS.destroy(ts)
  end

  @tag :scale
  test "65 MiB sorted set and set: replicated transfers preserve both indexes and survive source flush",
       %{s: s, ts: ts} do
    fill(ts, :zset)
    fill(ts, :set)

    ops = [
      {0, {:rename, "z", "scores"}},
      {0, {:renamenx, "s", "members"}},
      {1, {:set, "scores", "old"}},
      {0, {:move_key, "scores", 1}},
      {0, {:move_key, "members", 1}},
      {0, {:flushdb}}
    ]

    assert TS.tx(ts, ops) == List.duplicate({:ok, {}}, length(ops))
    assert V.zcard(s, 1, "scores") == {:ok, @size}
    assert {:ok, 1.0} = V.zscore(s, 1, "scores", member(1))
    assert {:ok, 1} = V.zrank(s, 1, "scores", member(1))
    assert V.scard(s, 1, "members") == {:ok, @size}
    assert {:ok, true} = V.sismember(s, 1, "members", member(0))
    TS.destroy(ts)
  end

  @tag :scale
  @tag :large_lua
  test "65 MiB set algebra: direct, mixed reads and Lua use ordered distinct members", %{
    s: s,
    ts: ts
  } do
    fill(ts, :set)
    a = member(0)
    b = member(@size - 1)
    assert {:ok, 4} = V.sadd(s, 0, "small", [b, "", a, <<255>>])
    assert {:ok, [^a, ^b]} = V.sinter(s, 0, ["s", "small", "s"])
    assert {:ok, 2} = V.sintercard(s, 0, ["small", "s"])
    assert {:ok, ["", <<255>>]} = V.sdiff(s, 0, ["small", "missing", "s"])
    assert {:ok, []} = V.sdiff(s, 0, ["s", "s"])
    assert {:ok, []} = V.sinter(s, 0, ["s", "missing"])
    assert {:ok, rows} = V.sunion(s, 0, ["small", "missing", "s", "small"])
    assert length(rows) == @size + 2
    assert hd(rows) == ""
    assert List.last(rows) == <<255>>

    rows
    |> tl()
    |> Enum.take(@size)
    |> Enum.with_index()
    |> Enum.each(fn {row, i} -> assert row == member(i) end)

    assert {:ok, true} = V.set(s, 0, "wrong", "value")

    assert {:ok, [{:ok, 2}, {:ok, ["s"]}, {:error, _}, {:ok, [^a, ^b]}]} =
             V.read_tx(s, 0, [
               {:sintercard, ["s", "small"]},
               {:first, 1},
               {:sunion, ["s", "wrong"]},
               {:sinter, ["s", "small"]}
             ])

    assert V.read_tx(s, 0, "return #ts.sunion({'s','small','s'})") == {:ok, @size + 2}

    assert {:ok, [3, [^a, ^b, "pending"], ["", <<255>>]]} =
             V.write_tx(s, 0, """
             ts.sadd('small',{'pending'})
             ts.sadd('s',{'pending'})
             return {ts.sintercard({'s','small'}),ts.sinter({'s','small'}),ts.sdiff({'small','s'})}
             """)

    assert {:ok, 3} = V.sintercard(s, 0, ["s", "small"])
    TS.destroy(ts)
  end

  @tag :scale
  test "65 MiB set membership and sampling preserve duplicates and pending writes", %{
    s: s,
    ts: ts
  } do
    fill(ts, :set)
    queries = [member(0), "", member(@size - 1), member(0), <<255>>]
    assert {:ok, [true, false, true, true, false]} = V.smismember(s, 0, "s", queries)
    assert {:ok, []} = V.smismember(s, 0, "s", [])
    assert {:ok, 0} = V.read_tx(s, 0, "return #ts.smismember('s',{})")
    assert {:ok, [false, false]} = V.smismember(s, 0, "missing", ["a", "a"])
    assert {:ok, []} = V.srandmember(s, 0, "missing", 3)
    assert {:ok, []} = V.srandmember(s, 0, "s", 0)

    assert {:error, "random sample exceeds one million entries"} =
             V.srandmember(s, 0, "s", -1_000_001)

    assert {:ok, sample} = V.srandmember(s, 0, "s", 37)
    assert length(sample) == 37
    assert length(Enum.uniq(sample)) == 37
    assert {:ok, flags} = V.smismember(s, 0, "s", sample)
    assert flags == List.duplicate(true, 37)
    assert {:ok, true} = V.set(s, 0, "wrong", "value")

    assert {:ok, [{:ok, [true, false, true, true, false]}, {:error, _}, {:error, _}, {:ok, [_]}]} =
             V.read_tx(s, 0, [
               {:smismember, "s", queries},
               {:smismember, "wrong", ["x"]},
               {:srandmember, "wrong", 1},
               {:srandmember, "s", 1}
             ])

    assert {:ok, [true, false, true]} =
             V.read_tx(s, 0, """
             local m=ts.srandmember('s',1)[1]
             return ts.smismember('s',{m,'missing',m})
             """)

    assert {:ok,
            [[false, true, false, true], [true, true, true], ["only", "only", "only"], ["only"]]} =
             V.write_tx(s, 0, """
             local old=ts.sfirst('s',1)[1]
             ts.srem('s',{old})
             ts.sadd('s',{'new'})
             ts.sadd('small',{'only','removed'})
             ts.srem('small',{'removed'})
             return {ts.smismember('s',{old,'new',old,'new'}),
                     ts.smismember('s',ts.srandmember('s',-3)),
                     ts.srandmember('small',-3),ts.srandmember('small',5)}
             """)

    assert {:ok, [false, true]} = V.smismember(s, 0, "s", [member(0), "new"])
    TS.destroy(ts)
  end

  @tag :scale
  test "65 MiB set pages seek in both directions and see pending members", %{s: s, ts: ts} do
    fill(ts, :set)
    assert TS.slast(ts, 0, "s", 2) == {:ok, [member(@size - 1), member(@size - 2)]}
    assert TS.sprev(ts, 0, "s", member(2), 2) == {:ok, [member(1), member(0)]}

    assert V.read_tx(s, 0, [
             {:sfirst, "s", 2, [min: {:excluded, member(0)}]},
             {:snext, "s", member(1), 4, [max: {:included, member(2)}]},
             {:sprev, "s", member(0), 1},
             {:slast, "s", 1, [prefix: <<0, 0, 0>>]}
           ]) == {:ok, [ok: [member(1), member(2)], ok: [member(2)], ok: [], ok: [member(255)]]}

    assert V.read_tx(s, 0, "return ts.sprev('s',ts.slast('s',1)[1],1)") ==
             {:ok, [member(@size - 2)]}

    assert {:ok, [["a"], ["a0"], ["a0"], ["a"]]} =
             V.write_tx(s, 0, """
             ts.sadd('s',{'a','a0','b'})
             ts.srem('s',{'b'})
             return {ts.sfirst('s',1,{prefix='a'}),ts.snext('s','a',1),
                     ts.slast('s',1),ts.sprev('s','a0',1)}
             """)

    TS.destroy(ts)
  end

  @tag :scale
  test "65 MiB sorted set pages use member order and return score first", %{s: s, ts: ts} do
    fill(ts, :zset)
    row = fn i -> {i * 1.0, member(i)} end
    assert TS.zfirst(ts, 0, "z", 2) == {:ok, [row.(0), row.(1)]}
    assert TS.zlast(ts, 0, "z", 1) == {:ok, [row.(@size - 1)]}
    assert TS.znext(ts, 0, "z", member(0), 1) == {:ok, [row.(1)]}
    assert TS.zprev(ts, 0, "z", member(1), 1) == {:ok, [row.(0)]}

    assert V.read_tx(s, 0, [
             {:zlast, "z", 2, [prefix: <<0, 0, 0>>]},
             {:zprev, "z", member(4), 4, [min: {:excluded, member(2)}]},
             {:znext, "z", member(@size - 1), 1}
           ]) == {:ok, [ok: [row.(255), row.(254)], ok: [row.(3)], ok: []]}

    assert V.read_tx(s, 0, "return ts.znext('z',ts.zfirst('z',1)[1][2],1)") ==
             {:ok, [[1, member(1)]]}

    assert V.write_tx(s, 0, """
           ts.zadd('z',{{7,'a'},{-2,'b'},{-2,'c'}})
           return {ts.zfirst('z',2,{min={'included','a'}}),ts.znext('z','a',2),
                   ts.zlast('z',2),ts.zprev('z','c',2)}
           """) ==
             {:ok,
              [
                [[7, "a"], [-2, "b"]],
                [[-2, "b"], [-2, "c"]],
                [[-2, "c"], [-2, "b"]],
                [[-2, "b"], [7, "a"]]
              ]}

    TS.destroy(ts)
  end

  @tag :scale
  test "65 MiB hash pages: exclusive cursors, ranges and Lua pending fields", %{s: s, ts: ts} do
    fill(ts, :hash)
    last = @size - 1
    pair = fn i -> {<<i::32>>, member(i)} end

    assert {:ok, [ok: first, ok: next, ok: tail, ok: prev, ok: empty]} =
             V.read_tx(s, 0, [
               {:hfirst, "h", 2},
               {:hnext, "h", <<1::32>>, 3,
                [min: {:included, <<3::32>>}, max: {:excluded, <<5::32>>}]},
               {:hlast, "h", 2},
               {:hprev, "h", <<5::32>>, 2, [prefix: <<0, 0, 0>>]},
               {:hnext, "h", <<last::32>>, 1}
             ])

    assert first == [pair.(0), pair.(1)]
    assert next == [pair.(3), pair.(4)]
    assert tail == [pair.(last), pair.(last - 1)]
    assert prev == [pair.(4), pair.(3)]
    assert empty == []
    assert V.read_tx(s, 0, "return ts.hlast('h',1)") == {:ok, [[<<last::32>>, member(last)]]}

    assert {:ok, [[["a", "one"]], [["b", "two"]], [["a", "one"]], [["b", "two"]]]} =
             V.write_tx(s, 0, """
             ts.hset('h','a','one')
             ts.hset('h','b','two')
             return {ts.hfirst('h',1,{prefix='a'}),ts.hnext('h','a',1),
                     ts.hprev('h','b',1),ts.hlast('h',1,{min={'included','a'}})}
             """)

    assert V.hlen(s, 0, "h") == {:ok, @size + 2}
    TS.destroy(ts)
  end

  @tag :scale
  test "65 MiB random fields: counts, distinct fields, values and Lua pairs", %{s: s, ts: ts} do
    fill(ts, :hash)
    assert {:ok, rows} = V.hrandfield(s, 0, "h", 37, true)
    assert length(Enum.uniq_by(rows, &elem(&1, 0))) == 37
    for {<<i::32>>, value} <- rows, do: assert(value == member(i))

    assert {:ok, [ok: [], ok: repeated, ok: []]} =
             V.read_tx(s, 0, [
               {:hrandfield, "h", 0, true},
               {:hrandfield, "h", -(@size + 1), false},
               {:hrandfield, "missing", 2, false}
             ])

    assert length(repeated) == @size + 1
    assert Enum.all?(repeated, fn <<i::32>> -> i < @size end)
    assert {:ok, fields} = V.hrandfield(s, 0, "h", @size + 1, false)
    assert length(Enum.uniq(fields)) == @size

    assert {:error, "random sample exceeds one million entries"} =
             V.hrandfield(s, 0, "h", -1_000_001, false)

    assert {:ok, [[<<i::32>>, value]]} = V.read_tx(s, 0, "return ts.hrandfield('h',1,true)")
    assert value == member(i)
    assert {:ok, 3} = V.read_tx(s, 0, "return #ts.hrandfield('h',-3,false)")
    TS.destroy(ts)
  end

  @tag :scale
  test "65 MiB Lua rank and count reads include pending score changes", %{s: s, ts: ts} do
    fill(ts, :zset)

    assert V.read_tx(s, 0, """
           local m=ts.zrange('z',1,1)[1][1]
           return {ts.zrank('z',m),ts.zrevrank('z',m),ts.zcount('z',-math.huge,math.huge),
                   ts.zcount('z',1,3),ts.zrank('z','absent')==nil}
           """) == {:ok, [1, @size - 2, @size, 3, true]}

    assert V.write_tx(s, 0, """
           ts.zadd('z',{{1,'a'},{1,'b'},{1.5,'c'}})
           ts.zrem('z',{'a'})
           return {ts.zrank('z','b'),ts.zrevrank('z','b'),ts.zcount('z',1,1.5),ts.zcount('z',2,1)}
           """) == {:ok, [2, @size - 1, 3, 0]}

    assert {:ok, 2} = V.zrank(s, 0, "z", "b")
    TS.destroy(ts)
  end

  @tag :scale
  test "65 MiB Lua sorted set ranges: negative ranks, inclusive scores and pending ties", %{
    s: s,
    ts: ts
  } do
    fill(ts, :zset)

    assert V.read_tx(s, 0, "return ts.zrange('z',-2,-1)") ==
             {:ok, [[member(@size - 2), @size - 2], [member(@size - 1), @size - 1]]}

    assert V.read_tx(s, 0, "return ts.zrangebyscore('z',-math.huge,1)") ==
             {:ok, [[member(0), 0], [member(1), 1]]}

    assert V.read_tx(s, 0, "return ts.zrangebyscore('z',16639,math.huge)") ==
             {:ok, [[member(@size - 1), @size - 1]]}

    assert {:ok, 0} = V.read_tx(s, 0, "return #ts.zrangebyscore('z',2,1)")
    expected = [[member(1), 1], ["a", 1], ["b", 1], ["half", 1.5]]

    assert V.write_tx(s, 0, """
           ts.zadd('z',{{1,'b'},{1,'a'},{1.5,'half'}})
           return {ts.zrange('z',1,4),ts.zrangebyscore('z',1,1.5)}
           """) == {:ok, [expected, expected]}

    assert V.read_tx(s, 0, "return ts.zrangebyscore('z',1,1.5)") == {:ok, expected}
    TS.destroy(ts)
  end

  @tag :scale
  @tag :large_lua
  test "65 MiB set: native reads and independent cross-database copies", %{s: s, ts: ts} do
    fill(ts, :set)
    assert {:ok, true} = V.copy(s, 0, "s", "s", false, 1)
    assert {:ok, false} = V.copy(s, 0, "s", "s", false, 1)
    assert {:ok, 1} = V.srem(s, 0, "s", [member(0)])
    assert {:ok, rows} = V.smembers(s, 1, "s")
    assert length(rows) == @size
    Enum.with_index(rows, fn row, i -> assert row == member(i) end)
    assert V.read_tx(s, 1, "return #ts.smembers('s')") == {:ok, @size}
    assert V.scard(s, 0, "s") == {:ok, @size - 1}
    TS.destroy(ts)
  end

  @tag :scale
  @tag :large_lua
  test "65 MiB hash: COPY replaces a destination and preserves field order", %{s: s, ts: ts} do
    fill(ts, :hash)
    assert {:ok, true} = V.set(s, 0, "dst", "old")

    assert {:ok, true} =
             V.write_tx(s, 0, """
             ts.hset('h',string.char(0,0,0,0),'updated')
             return ts.copy('h','dst',true)
             """)

    assert {:ok, 1} = V.hdel(s, 0, "h", [<<0::32>>])
    assert {:ok, pairs} = V.hgetall(s, 0, "dst")
    assert length(pairs) == @size
    assert hd(pairs) == {<<0::32>>, "updated"}

    Enum.each(Enum.with_index(tl(pairs), 1), fn {pair, i} ->
      assert pair == {<<i::32>>, member(i)}
    end)

    assert {:ok, [ok: keys, ok: ["dst"], ok: true, ok: 7, ok: values]} =
             V.read_tx(s, 0, [
               {:hkeys, "dst"},
               {:first, 1},
               {:hexists, "dst", <<0::32>>},
               {:hstrlen, "dst", <<0::32>>},
               {:hvals, "dst"}
             ])

    assert Enum.zip(keys, values) == pairs
    assert V.read_tx(s, 0, "return ts.hgetall('dst')[string.char(0,0,0,0)]") == {:ok, "updated"}
    TS.destroy(ts)
  end

  @tag :scale
  test "65 MiB list: pending writes survive swaps and a flush of the other database", %{
    s: s,
    ts: ts
  } do
    fill(ts, :list)
    n = @size + 1

    assert {:ok, [ok: ^n, ok: true, ok: true, ok: 1, ok: true, ok: "head", ok: true]} =
             V.write_tx(s, 0, [
               {:lpush, "l", ["head"]},
               {:swapdb, 1},
               {:flushdb},
               {:incr, "counter"},
               {:swapdb, 1},
               {:lpop, "l"},
               {:copy, "l", "backup", false, 1}
             ])

    assert {:ok, "1"} = V.get(s, 1, "counter")
    assert V.llen(s, 1, "backup") == {:ok, @size}
    assert V.lrange(s, 1, "backup", 0, 0) == {:ok, [member(0)]}

    assert V.write_tx(s, 0, "ts.swapdb(1); ts.rpop('backup'); return ts.llen('backup')") ==
             {:ok, @size - 1}

    assert V.llen(s, 1, "l") == {:ok, @size}
    TS.destroy(ts)
  end

  @tag :scale
  test "65 MiB sorted set: replication copies both indexes before flushing the source", %{
    s: s,
    ts: ts
  } do
    fill(ts, :zset)

    assert [{:ok, _}, {:ok, _}, {:ok, _}] =
             TS.tx(ts, [
               {0, {:copy, "z", "backup", true, 1}},
               {0, {:flushdb}},
               {1, {:zrem, "backup", [member(0)]}}
             ])

    assert {:ok, 0} = V.zcard(s, 0, "z")
    assert V.zcard(s, 1, "backup") == {:ok, @size - 1}
    assert {:ok, 0} = V.zrank(s, 1, "backup", member(1))
    assert {:ok, 1.0} = V.zscore(s, 1, "backup", member(1))
    TS.destroy(ts)
  end

  @tag :scale
  test "65 MiB list and set: replication batches keep pending writes atomic", %{s: s, ts: ts} do
    fill(ts, :list)
    fill(ts, :set)
    ops = [{0, {:lpush, "l", ["new"]}}, {0, {:incrby, "counter", 1}}, {0, {:sadd, "s", ["new"]}}]
    assert [{:ok, _}, {:ok, _}, {:ok, _}] = TS.tx(ts, ops)
    assert {:ok, ["new"]} = V.lrange(s, 0, "l", 0, 0)
    assert {:ok, true} = V.sismember(s, 0, "s", "new")
    assert {:ok, "1"} = V.get(s, 0, "counter")

    if match?({:rocksdb, _, _}, ts) do
      assert [{:ok, _}, {:ok, _}, {:error, _}] =
               TS.tx(
                 ts,
                 [
                   {0, {:lpop, "l"}},
                   {0, {:srem, "s", ["new"]}},
                   {0, {:hincrby, "counter", "f", 1}}
                 ],
                 true
               )

      assert {:ok, ["new"]} = V.lrange(s, 0, "l", 0, 0)
      assert {:ok, true} = V.sismember(s, 0, "s", "new")
    end

    TS.destroy(ts)
  end

  @tag :scale
  test "65 MiB set: duplicate removal, insertion and move", %{s: s, ts: ts} do
    fill(ts, :set)

    assert {:ok, [ok: 1, ok: 1, ok: true]} =
             V.write_tx(s, 0, [
               {:srem, "s", [member(0), member(0)]},
               {:sadd, "s", [member(1), "new"]},
               {:smove, "s", "dest", member(2)}
             ])

    assert V.scard(s, 0, "s") == {:ok, @size - 1}
    assert {:ok, true} = V.sismember(s, 0, "dest", member(2))
    assert {:ok, false} = V.sismember(s, 0, "s", member(0))

    assert {:ok, [ok: 1, ok: 1]} =
             V.write_tx(s, 0, [{:sadd, "dest", ["new"]}, {:sinterstore, "s", ["s", "dest"]}])

    assert {:ok, ["new"]} = V.smembers(s, 0, "s")
    TS.destroy(ts)
  end

  @tag :scale
  test "65 MiB list: edits, moves, trim and pops", %{s: s, ts: ts} do
    fill(ts, :list)
    first = member(0)
    last = member(@size - 1)
    n = @size + 1
    inserted = n + 1

    assert {:ok,
            [
              ok: ^n,
              ok: true,
              ok: ^inserted,
              ok: 1,
              ok: "head",
              ok: [^first],
              ok: ^last,
              ok: true
            ]} =
             V.write_tx(s, 0, [
               {:lpushx, "l", ["head"]},
               {:lset, "l", 1, first},
               {:linsert, "l", :before, first, "temp"},
               {:lrem, "l", -1, "temp"},
               {:lmove, "l", "dest", :left, :right},
               {:lpop, "l", 1},
               {:rpop, "l"},
               {:ltrim, "l", 1, -2}
             ])

    assert V.llen(s, 0, "l") == {:ok, @size - 4}
    assert V.lrange(s, 0, "l", 0, 0) == {:ok, [member(2)]}
    TS.destroy(ts)
  end

  @tag :scale
  test "65 MiB sorted set: scores, rank, range deletes and both indexes", %{s: s, ts: ts} do
    fill(ts, :zset)
    m = member(1)

    assert {:ok, [ok: 1, ok: 1, ok: -1.0, ok: [{^m, -1.0}], ok: 1, ok: 2, ok: 1]} =
             V.write_tx(s, 0, [
               {:zrem, "z", [member(0)]},
               {:zadd, "z", [{1, "extra"}], [:nx]},
               {:zincrby, "z", -2.0, m},
               {:zpopmin, "z", 1},
               {:zremrangebyrank, "z", 0, 0},
               {:zremrangebyscore, "z", {:included, 2}, {:excluded, 4}},
               {:zremrangebylex, "z", {:included, member(4)}, {:included, member(4)}}
             ])

    assert V.zcard(s, 0, "z") == {:ok, @size - 5}
    assert {:ok, nil} = V.zscore(s, 0, "z", member(4))
    assert {:ok, 0} = V.zrank(s, 0, "z", member(5))

    assert {:ok, [ok: 260, ok: 260]} =
             V.write_tx(s, 0, [
               {:zrangestore, "page", "z", 0, 259, [:rev]},
               {:zinterstore, "z", ["page", "z"], [2, 1], :sum}
             ])

    assert V.zscore(s, 0, "z", member(@size - 1)) == {:ok, (@size - 1) * 3.0}
    assert {:ok, 260} = V.zcard(s, 0, "z")
    assert {:ok, [ok: 258]} = V.write_tx(s, 0, [{:zremrangebyrank, "z", 1, -2}])
    assert {:ok, 2} = V.zcard(s, 0, "z")
    TS.destroy(ts)
  end
end
