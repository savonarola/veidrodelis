defmodule Vdr.TS.RocksDB.EngineTest do
  use ExUnit.Case, parameterize: [%{engine: :memory}, %{engine: :rocksdb}]
  alias Veidrodelis, as: V
  alias Vdr.TS
  @moduletag :tmp_dir

  setup %{engine: engine, tmp_dir: path} do
    storage = if engine == :memory, do: :memory, else: {:rocksdb, path: path}
    {:ok, {Vdr.Store, ts} = store} = V.standalone_storage(storage: storage)
    %{ts: ts, store: store, storage: storage}
  end

  test "write results, read transactions, Lua and ordered buffered writes", %{store: s, ts: ts} do
    assert {:ok, true} = V.set(s, 0, "counter", "1")
    assert {:ok, [ok: 2, ok: 5]} = V.write_tx(s, 0, [{:incr, "counter"}, {:incrby, "counter", 3}])
    assert {:ok, compiled} = V.lua_load(s, "return ts.incr('counter')")
    assert {:ok, 6} = V.write_tx(s, 0, compiled)
    assert {:ok, "6"} = V.read_tx(s, 0, "return ts.get('counter')")
    assert {:ok, a} = V.write_async(s, 0, {:incr, "counter"})
    assert {:ok, b} = V.write_async(s, 0, {:incr, "counter"})
    assert :ok = V.await(b)
    assert {:ok, 7} = V.result(a)
    assert {:ok, 8} = V.result(b)
    assert {:ok, "8"} = V.get(s, 0, "counter")
    assert :ok = TS.destroy(ts)
  end

  test "Lua cursors see pending writes across page boundaries", %{store: s, ts: ts} do
    script = """
    for i = 1, 1030 do ts.set(string.format('k%04d', i), 'v') end
    local rows, rest = ts.next(ts.scan({prefix='k'}), 513)
    local tail = ts.all(rest, {limit=128})
    return {#rows, rows[513], #tail, tail[1], tail[#tail]}
    """

    assert {:ok, [513, "k0513", 517, "k0514", "k1030"]} = V.write_tx(s, 0, script)
    assert {:error, _} = V.read_tx(s, 0, "return ts.next(ts.scan(), 0)")
    assert {:error, _} = V.read_tx(s, 0, "return ts.all(ts.scan(), {bad=1})")
    assert {:ok, "v"} = V.get(s, 0, "k1030")
    :ok = TS.destroy(ts)
  end

  test "all collection types and cross-database writes", %{store: s, ts: ts} do
    ops = [
      {:hset, "h", [{"f", "1"}]},
      {:hincrby, "h", "f", 2},
      {:rpush, "l", ["a", "b"]},
      {:sadd, "s", ["a", "b"]},
      {:zadd, "z", [{1.0, "m"}], []}
    ]

    assert {:ok, results} = V.write_tx(s, 0, ops)
    assert Enum.all?(results, &match?({:ok, _}, &1))

    assert {:ok, [ok: [{"f", "3"}], ok: 2, ok: 2, ok: 0]} =
             V.read_tx(s, 0, [{:hgetall, "h"}, {:llen, "l"}, {:scard, "s"}, {:zrank, "z", "m"}])

    assert {:ok, true} = V.move(s, 0, "l", 1)
    assert {:ok, ["a", "b"]} = V.lrange(s, 1, "l", 0, -1)
    assert {:ok, []} = V.lrange(s, 0, "l", 0, -1)
    :ok = TS.destroy(ts)
  end

  test "replication commands and native reads use the TS interface", %{ts: ts} do
    ops = [
      {0, {:set, "n", "1"}},
      {0, {:hset, "h", "f", "one"}},
      {0, {:hset, "h", "g", "two"}},
      {1, {:zadd, "z", [{1.0, "a"}, {-1.0, "b"}], []}}
    ]

    assert TS.tx(ts, ops) == List.duplicate({:ok, {}}, length(ops))
    assert {:ok, ["one", "two", nil]} = TS.hmget(ts, 0, "h", ["f", "g", "x"])
    assert {:ok, ["b", "a"]} = TS.zrange(ts, 1, "z", 0, -1, false)
    assert [{:ok, _}, {:ok, _}] = TS.tx(ts, [{0, {:incr, "n"}}, {0, {:hdel, "h", ["g"]}}])
    assert {:ok, [ok: "2", ok: nil]} = TS.read_tx(ts, 0, [{:get, "n"}, {:hget, "h", "g"}])
    :ok = TS.destroy(ts)
  end
end
