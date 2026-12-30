defmodule Vdr.TS.RocksDB.WindowTest do
  use ExUnit.Case
  alias Veidrodelis, as: V
  alias Vdr.TS
  @moduletag :tmp_dir

  setup %{tmp_dir: path} do
    opts = [storage: {:rocksdb, path: path, cache_mb: 8, buffer_mb: 8}]
    {:ok, {Vdr.Store, ts} = s} = V.standalone_storage(opts)
    %{opts: opts, ts: ts, s: s}
  end

  test "snapshot reads and Lua do not wait for the writer", %{s: s, ts: {:rocksdb, pid, _} = ts} do
    assert {:ok, true} = V.set(s, 0, "a", "1")
    assert {:ok, 1} = V.hset(s, 0, "b", "f", "2")
    :sys.suspend(pid)

    try do
      reader =
        Task.async(fn ->
          assert {:ok, "1"} = V.get(s, 0, "a")
          assert {:ok, ["a", "b"]} = V.all(s, 0, [])
          assert {:ok, [{"f", "2"}]} = V.hall(s, 0, "b")
          assert {:ok, compiled} = V.lua_load(s, "return ts.get(ts.all(ts.scan())[1])")
          assert {:ok, "1"} = V.read_tx(s, 0, compiled)

          assert {:ok, [ok: ["a"], error: "WRONGTYPE:" <> _, ok: ["b"], error: _, ok: "2"]} =
                   V.read_tx(s, 0, [
                     {:first, 1},
                     {:get, "b"},
                     {:next, "a", 1},
                     {:unknown, "a"},
                     {:hget, "b", "f"}
                   ])
        end)

      Task.await(reader, 3000)
    after
      :sys.resume(pid)
      TS.destroy(ts)
    end
  end

  test "cursor pages preserve ordering and list offsets across windows", %{s: s, ts: ts} do
    names = for i <- 1..1350, do: String.pad_leading("#{i}", 4, "0")
    pairs = for name <- names, do: {name, name}
    scores = for name <- names, do: {1.0, name}

    ops = [
      {:sadd, "s", names},
      {:rpush, "l", names},
      {:hmset, "h", pairs},
      {:zadd, "z", scores, []}
    ]

    assert Enum.all?(TS.tx(ts, for(op <- ops, do: {0, op})), &match?({:ok, _}, &1))
    reverse = Enum.reverse(names)
    assert {:ok, ^names} = V.lall(s, 0, "l")
    assert {:ok, ^reverse} = V.lall(s, 0, "l", direction: :desc)
    assert {:ok, ^pairs} = V.hall(s, 0, "h")
    assert {:ok, ^reverse} = V.sall(s, 0, "s", direction: :desc)
    assert {:ok, rows} = V.zall(s, 0, "z", order_by: :score)
    assert Enum.map(rows, &elem(&1, 0)) == names
    assert {:ok, ^reverse} = V.read_tx(s, 0, "return ts.all(ts.lscan('l',{direction='desc'}))")
    assert {:ok, ^names} = V.read_tx(s, 0, "return ts.all(ts.sscan('s'))")

    assert {:ok, [1350, "0513", "1350"]} =
             V.read_tx(
               s,
               0,
               "local t=ts.all(ts.zscan('z',{order_by='score'})); return {#t,t[513][1],t[1350][1]}"
             )

    TS.destroy(ts)
  end

  test "database swaps and flushes share the commit with writes and survive reopen", %{
    s: s,
    ts: ts,
    opts: opts
  } do
    V.set(s, 1, "n", "8")
    V.hset(s, 0, "h", "a", "b")
    assert {:ok, 9} = V.write_tx(s, 0, "ts.swapdb(1);return ts.incr('n')")
    assert {:ok, "b"} = V.hget(s, 1, "h", "a")
    assert {:ok, [ok: true, ok: true]} = V.write_tx(s, 1, [{:flushdb}, {:set, "k", "v"}])
    TS.destroy(ts)
    {:ok, {Vdr.Store, ts} = s} = V.standalone_storage(opts)
    assert {:ok, "9"} = V.get(s, 0, "n")
    assert {:ok, nil} = V.hget(s, 1, "h", "a")
    assert {:ok, "v"} = V.get(s, 1, "k")
    assert {:ok, true} = V.write_tx(s, 0, "ts.flushall();return ts.set('after','1')")
    assert {:ok, nil} = V.get(s, 1, "k")
    assert {:ok, ["after"]} = V.all(s, 0, [])
    TS.destroy(ts)
  end

  @tag scale: true, timeout: :infinity
  test "large hash pages and Lua field reads bypass the import budget", %{s: s, ts: ts} do
    value = :crypto.strong_rand_bytes(4096)

    for base <- 0..16383//256 do
      ops = for i <- base..(base + 255), do: {0, {:hset, "h", <<i::32>>, value}}
      assert Enum.all?(TS.tx(ts, ops), &match?({:ok, _}, &1))
    end

    assert {:ok, [{<<0::32>>, ^value}], _} = V.hnext(s, 0, "h", limit: 1)
    assert {:ok, ^value} = V.read_tx(s, 0, "return ts.hget('h',string.char(0,0,0,0))")

    assert {:ok, ^value} =
             V.read_tx(s, 0, "local rows=ts.next(ts.hscan('h'),1); return rows[1][2]")

    assert {:ok, [ok: true, ok: 1]} =
             V.write_tx(s, 0, [{:set, "committed", "x"}, {:hdel, "h", [<<0::32>>]}])

    assert {:ok, "x"} = V.get(s, 0, "committed")
    assert {:ok, nil} = V.hget(s, 0, "h", <<0::32>>)
    assert {:ok, ^value} = V.hget(s, 0, "h", <<1::32>>)
    TS.destroy(ts)
  end

  @tag scale: true, timeout: :infinity
  test "one GiB of unrelated values stays out of the command workspace", %{s: s, ts: ts} do
    value = :crypto.strong_rand_bytes(4096)

    for base <- 0..262_143//256 do
      ops = for i <- base..(base + 255), do: {0, {:set, <<i::64>>, value}}
      assert Enum.all?(TS.tx(ts, ops), &match?({:ok, _}, &1))
    end

    {:rocksdb, pid, db} = ts
    :ok = Vdr.TS.RocksDB.flush(db)
    :erlang.garbage_collect(pid)
    before = rss()
    assert {:ok, true} = V.set(s, 0, "pointer", "counter")
    assert {:ok, 1} = V.write_tx(s, 0, "return ts.incr(ts.get('pointer'))")
    assert {:ok, "1"} = V.read_tx(s, 0, "return ts.get(ts.get('pointer'))")
    assert {:ok, [<<0::64>>, <<1::64>>], _} = V.next(s, 0, limit: 2)

    assert {:ok, [<<0::64>>, <<1::64>>]} =
             V.read_tx(s, 0, "local page=ts.next(ts.scan(),2); return page")

    assert {:ok, true} = V.copy(s, 0, "counter", "copy", true, 1)
    assert {:ok, true} = V.write_tx(s, 0, "return ts.swapdb(1)")
    assert {:ok, "1"} = V.get(s, 0, "copy")
    delta = rss() - before
    IO.puts("1 GiB shared API: RSS delta #{delta} KiB")
    assert delta < 128 * 1024
    TS.destroy(ts)
  end

  defp rss do
    [_, rss] = Regex.run(~r/VmRSS:\s+(\d+)/, File.read!("/proc/self/status"))
    String.to_integer(rss)
  end
end
