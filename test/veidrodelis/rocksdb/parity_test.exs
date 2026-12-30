defmodule Vdr.TS.RocksDB.ParityTest do
  use ExUnit.Case, parameterize: [%{engine: :memory}, %{engine: :rocksdb}]
  alias Veidrodelis, as: V
  @moduletag :tmp_dir

  setup %{engine: engine, tmp_dir: path} do
    storage = if engine == :memory, do: engine, else: {:rocksdb, path: path}
    {:ok, store} = V.standalone_storage(storage: storage, commit_interval: 10)
    %{store: store}
  end

  test "source and compiled Lua expressions return values", %{store: store} do
    assert {:ok, true} = V.set(store, 0, "k", "v")

    for {expression, expected} <- [{"ts.get('k')", "v"}, {"1 + 1", 2}] do
      assert {:ok, ^expected} = V.read_tx(store, 0, expression)
      assert {:ok, compiled} = V.lua_load(store, expression)
      assert {:ok, ^expected} = V.read_tx(store, 0, compiled)
    end

    assert {:ok, 1} = V.write_tx(store, 0, "ts.incr('counter')")
  end

  test "explicit close flushes pending writes and invalidates shared handles", %{store: store} do
    assert {:ok, ticket} = V.write_async(store, 0, {:incr, "counter"})
    assert :ok = V.close(store)
    assert {:ok, 1} = V.result(ticket)
    assert {:error, :closed} = V.get(store, 0, "counter")
    assert {:error, _} = V.incr(store, 0, "counter")
    assert :ok = V.close(store)
  end

  test "buffered writes keep 64-bit databases separate", %{store: store} do
    large = 4_294_967_296
    assert {:ok, nil} = V.get(store, large, "n")
    assert {:ok, a} = V.write_async(store, 0, {:set, "n", "a"})
    assert {:ok, b} = V.write_async(store, large, {:set, "n", "b"})
    assert :ok = V.await(b)
    assert {:ok, true} = V.result(a)
    assert {:ok, true} = V.result(b)
    assert {:ok, "a"} = V.get(store, 0, "n")
    assert {:ok, "b"} = V.read_tx(store, large, "ts.get('n')")
    assert {:ok, ["n"]} = V.all(store, large, [])
    assert {:ok, true} = V.write_tx(store, large, "ts.flushall()")
    assert {:ok, nil} = V.get(store, large, "n")
  end

  test "infinite scores survive point reads, ranges, cursors and removal", %{store: s} do
    assert {:ok, 3} = V.zadd(s, 0, "z", [{:neg_inf, "a"}, {0.0, "b"}, {:pos_inf, "c"}])
    assert {:ok, :pos_inf} = V.zscore(s, 0, "z", "c")
    assert {:ok, :neg_inf} = V.read_tx(s, 0, "ts.zscore('z','a')")
    assert {:ok, [ok: 1]} = V.read_tx(s, 0, [{:zcount, "z", :pos_inf, :pos_inf}])

    assert {:ok, [{"a", :neg_inf}, {"b", +0.0}, {"c", :pos_inf}]} =
             V.zall(s, 0, "z", order_by: :score)

    assert {:ok, [ok: [{"c", :pos_inf}]]} =
             V.read_tx(s, 0, [{:zrangebyscore, "z", :pos_inf, :pos_inf, true}])

    assert {:ok, [ok: 1]} =
             V.write_tx(s, 0, [{:zrangestore, "out", "z", "(-inf", "(+inf", [:byscore]}])

    assert {:ok, 1} = V.zremrangebyscore(s, 0, "z", {:included, :pos_inf}, {:included, :pos_inf})
    assert {:ok, [{"a", :neg_inf}]} = V.zpopmin(s, 0, "z", 1)
  end
end
