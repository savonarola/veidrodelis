defmodule Vdr.TS.RocksDB.StreamTest do
  use ExUnit.Case
  alias Vdr.TS.RocksDB.Stream
  @moduletag :tmp_dir
  @client [host: "127.0.0.1", port: 26378]

  setup %{tmp_dir: path} do
    stream = "rocks-" <> Base.encode16(:crypto.strong_rand_bytes(12))
    {:ok, redis} = Redix.start_link(@client)

    on_exit(fn ->
      {:ok, redis} = Redix.start_link(@client)
      Redix.command!(redis, ["DEL", stream])
      Redix.stop(redis)
    end)

    opts = [
      storage: {:rocksdb, [path: path]},
      source: {stream, @client},
      source_id: "source-a",
      version: 1,
      callback: StreamFold
    ]

    %{opts: opts, redis: redis, stream: stream}
  end

  defp wait(fun, attempts \\ 200)
  defp wait(_, 0), do: flunk("projection did not reach expected state")

  defp wait(fun, attempts) do
    unless fun.() do
      Process.sleep(10)
      wait(fun, attempts - 1)
    end
  end

  defp ready(pid, id),
    do: wait(fn -> Stream.status(pid) == %{ready: true, phase: :streaming, id: id} end)

  defp append(ctx, fields \\ ["v", "1"]),
    do: Redix.command!(ctx.redis, ["XADD", ctx.stream, "*" | fields])

  defp check(pid, ids) do
    assert {:ok, [ok: count, ok: ^ids]} =
             Stream.read_tx(pid, 0, [{:get, "count"}, {:lrange, "ids", 0, -1}])

    assert count == to_string(length(ids))
  end

  test "one fold works with either engine and readers follow replacements", ctx do
    for opts <- [Keyword.delete(ctx.opts, :storage), ctx.opts] do
      first = append(ctx)
      {:ok, pid} = Stream.start_link(opts)
      reader = Stream.reader(pid)
      ready(pid, first)
      assert {:ok, [ok: "1"]} = Stream.read_tx(reader, 0, [{:get, "count"}])
      next = Redix.command!(ctx.redis, ["XADD", ctx.stream, "MAXLEN", "1", "*", "v", "2"])
      ready(pid, next)
      check(reader, [next])
      GenServer.stop(pid)
      assert {:error, :not_ready} = Stream.read_tx(reader, 0, [{:get, "count"}])
      Redix.command!(ctx.redis, ["DEL", ctx.stream])
    end
  end

  test "publish offline, catch up from a checkpoint and rebuild after trim", ctx do
    first = append(ctx)
    {:ok, pid} = Stream.start_link(ctx.opts)
    ready(pid, first)
    GenServer.stop(pid)
    second = append(ctx)
    offline = Keyword.put(ctx.opts, :source, {ctx.stream, [host: "127.0.0.1", port: 1]})
    {:ok, pid} = Stream.start_link(offline)
    check(pid, [first])
    GenServer.stop(pid)
    {:ok, pid} = Stream.start_link(ctx.opts)
    ready(pid, second)
    check(pid, [first, second])
    third = Redix.command!(ctx.redis, ["XADD", ctx.stream, "MAXLEN", "1", "*", "v", "3"])
    ready(pid, third)
    check(pid, [third])
    GenServer.stop(pid)

    assert {:error, :incompatible_source} =
             GenServer.start(Stream, Keyword.put(ctx.opts, :version, 2))
  end

  test "abrupt VM exits before and after a batch preserve exactly the committed fold", ctx do
    first = append(ctx)

    {:ok, peer, _} =
      :peer.start_link(%{
        connection: :standard_io,
        args: [~c"+S", ~c"2", ~c"-pa" | :code.get_path()]
      })

    {:ok, _} = :peer.call(peer, :application, :ensure_all_started, [:veidrodelis])
    {:ok, pid} = :peer.call(peer, GenServer, :start, [Stream, ctx.opts])
    wait(fn -> :peer.call(peer, Stream, :status, [pid]).phase == :streaming end)
    second = append(ctx)
    wait(fn -> :peer.call(peer, Stream, :status, [pid]).id == second end)
    # Pause the next callback after the previous live batch has committed.
    :ok = :peer.call(peer, :persistent_term, :put, [:crash_test, true])
    third = append(ctx, ["pause", "1"])
    wait(fn -> is_pid(:peer.call(peer, :erlang, :whereis, [:before_commit])) end)
    ref = Process.monitor(peer)
    :peer.cast(peer, :erlang, :halt, [77])
    assert_receive {:DOWN, ^ref, :process, ^peer, _}, 5000
    {:ok, db} = Vdr.TS.RocksDB.open(ctx.tmp_dir)
    assert {:ok, {_, ^second, _}} = Vdr.TS.RocksDB.checkpoint(db)
    assert {:ok, "2"} = Vdr.TS.RocksDB.get(db, 0, "count")
    :ok = Vdr.TS.RocksDB.close(db)
    {:ok, pid} = Stream.start_link(ctx.opts)
    ready(pid, third)
    check(pid, [first, second, third])
    GenServer.stop(pid)
  end

  test "a VM exit during initial replay keeps partial data private and resumes at its cursor",
       ctx do
    cmds = List.duplicate(["XADD", ctx.stream, "*", "v", "1"], 256)
    ids = Redix.pipeline!(ctx.redis, cmds)
    last = append(ctx, ["pause", "1"])

    {:ok, peer, _} =
      :peer.start_link(%{
        connection: :standard_io,
        args: [~c"+S", ~c"2", ~c"-pa" | :code.get_path()]
      })

    {:ok, _} = :peer.call(peer, :application, :ensure_all_started, [:veidrodelis])
    :ok = :peer.call(peer, :persistent_term, :put, [:crash_test, true])
    {:ok, _pid} = :peer.call(peer, GenServer, :start, [Stream, ctx.opts])
    wait(fn -> is_pid(:peer.call(peer, :erlang, :whereis, [:before_commit])) end)
    ref = Process.monitor(peer)
    :peer.cast(peer, :erlang, :halt, [77])
    assert_receive {:DOWN, ^ref, :process, ^peer, _}, 5000
    offline = Keyword.put(ctx.opts, :source, {ctx.stream, [host: "127.0.0.1", port: 1]})
    {:ok, pid} = Stream.start_link(offline)
    assert Stream.status(pid).id == List.last(ids)
    assert {:error, :not_ready} = Stream.read_tx(pid, 0, [{:get, "count"}])
    GenServer.stop(pid)
    {:ok, pid} = Stream.start_link(ctx.opts)
    ready(pid, last)
    check(pid, ids ++ [last])
    GenServer.stop(pid)
  end

  test "reject a malformed marker without overwriting the directory", ctx do
    {:ok, db} = Vdr.TS.RocksDB.open(ctx.tmp_dir)
    :ok = Vdr.TS.rocks_commit(db, [], "bad marker", true)
    :ok = Vdr.TS.RocksDB.close(db)
    assert {:error, :invalid_checkpoint} = GenServer.start(Stream, ctx.opts)
    {:ok, db} = Vdr.TS.RocksDB.open(ctx.tmp_dir)
    assert {:ok, "bad marker"} = Vdr.TS.rocks_checkpoint(db)
    :ok = Vdr.TS.RocksDB.close(db)
  end

  test "each WAL policy supports checkpointed writes and exclusive directory ownership", ctx do
    id = append(ctx)

    for policy <- [:async, :sync, {:interval, 10}] do
      path = Path.join(ctx.tmp_dir, inspect(policy))
      opts = Keyword.put(ctx.opts, :storage, {:rocksdb, path: path, wal: policy})
      {:ok, pid} = Stream.start_link(opts)
      ready(pid, id)
      assert {:error, _} = Vdr.TS.RocksDB.open(path)
      send(pid, :sync_wal)
      check(pid, [id])
      GenServer.stop(pid)
      {:ok, db} = Vdr.TS.RocksDB.open(path)
      assert {:ok, {_, ^id, _}} = Vdr.TS.RocksDB.checkpoint(db)
      :ok = Vdr.TS.RocksDB.close(db)
    end
  end
end
