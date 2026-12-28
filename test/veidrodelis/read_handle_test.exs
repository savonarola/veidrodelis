defmodule Veidrodelis.ReadHandleTest do
  use ExUnit.Case, async: false
  use CommandMatchers

  alias Vdr.{Registry, TS}
  alias Vdr.Projection.Storage
  alias Vdr.Redis.Projection
  alias Veidrodelis, as: V

  defp snapshot(state, value) do
    {:ok, loading} = Storage.begin_rebuild(state)
    fill(loading.new_ts_storage, value)
    {:ok, ready} = Storage.declare_ready(loading)
    ready
  end

  defp fill(storage, value) do
    assert [{:ok, _}, {:ok, _}] =
             TS.tx(storage, [{3, {:set, "k", value}}, {3, {:hset, "h", "f", value}}])
  end

  test "handles follow full snapshots and reject diverged data" do
    id = make_ref()
    assert {:error, :not_connected} = V.handle(id)
    {:ok, projection} = Projection.init(id: id, transaction_limit: 1)
    {:ok, handle} = V.handle(id)
    assert {:error, :not_ready} = V.get(handle, 3, "k")
    state = snapshot(projection.storage, "old")
    {:ok, loading} = Storage.begin_rebuild(state)
    fill(loading.new_ts_storage, "new")
    assert {:ok, "old"} = V.get(handle, 3, "k")
    {:ok, state} = Storage.declare_ready(loading)
    assert {:ok, "new"} = V.get(handle, 3, "k")

    cmd = %{db: 3, command: {:set, "k", "unexpected"}}

    assert {:resync, _, diverged} =
             Projection.handle_commands(%{projection | storage: state}, [
               %{command: {:multi}},
               cmd,
               cmd
             ])

    assert {:error, :diverged} = V.get(handle, 3, "k")
    assert {:error, :diverged} = V.read_tx(handle, 3, [])
    snapshot(diverged.storage, "recovered")
    assert {:ok, "recovered"} = V.hget(handle, 3, "h", "f")
  end

  test "owner death invalidates reads before registry cleanup and replacement restores them" do
    id = make_ref()
    parent = self()

    owner =
      spawn(fn ->
        {:ok, state} = Storage.init(id, :redis)
        snapshot(state, "old")
        send(parent, :ready)
        Process.sleep(:infinity)
      end)

    assert_receive :ready, 1000
    {:ok, handle} = V.handle(id)
    assert {:ok, "old"} = V.get(handle, 3, "k")
    :sys.suspend(Registry)

    try do
      Process.exit(owner, :kill)

      assert_within 1000 do
        assert {:error, :not_connected} = V.get(handle, 3, "k")
      end

      assert {:ok, _} = Registry.lookup(id)
    after
      :sys.resume(Registry)
    end

    assert_within 1000 do
      assert :not_found = Registry.lookup(id)
    end

    {:ok, state} = Storage.init(id, :redis)
    assert {:error, :not_ready} = V.read_tx(handle, 3, [])
    snapshot(state, "replacement")
    assert {:ok, "replacement"} = V.get(handle, 3, "k")
    assert :ok = Registry.unregister(self(), id)
    assert {:error, :not_connected} = V.get(handle, 3, "k")
  end

  test "standalone reads match command lists for IDs and handles" do
    id = make_ref()
    {:ok, state} = Storage.init(id, :redis)
    ready = snapshot(state, "value")
    {:ok, handle} = V.handle(id)

    assert [{:ok, _}, {:ok, _}, {:ok, _}] =
             TS.tx(ready.ts_storage, [
               {3, {:rpush, "l", ["a", "b"]}},
               {3, {:sadd, "s", ["a"]}},
               {3, {:zadd, "z", [{1.0, "a"}, {2.0, "b"}], []}}
             ])

    commands = [
      {:get, "k"},
      {:first, 2},
      {:last, 2},
      {:next, "l", 2},
      {:prev, "l", 2},
      {:llen, "l"},
      {:lrange, "l", 1, -1},
      {:smembers, "s"},
      {:scard, "s"},
      {:sismember, "s", "a"},
      {:smismember, "s", ["a", "b"]},
      {:srandmember, "s", 1},
      {:sunion, ["s", "absent"]},
      {:sinter, ["s", "absent"]},
      {:sdiff, ["s", "absent"]},
      {:sintercard, ["s"]},
      {:sfirst, "s", 1},
      {:slast, "s", 1},
      {:snext, "s", "", 1},
      {:sprev, "s", "b", 1},
      {:hget, "h", "f"},
      {:hmget, "h", ["f", "absent"]},
      {:hgetall, "h"},
      {:hkeys, "h"},
      {:hvals, "h"},
      {:hlen, "h"},
      {:hexists, "h", "f"},
      {:hstrlen, "h", "f"},
      {:hrandfield, "h", 1, false},
      {:hfirst, "h", 1},
      {:hlast, "h", 1},
      {:hnext, "h", "", 1},
      {:hprev, "h", "g", 1},
      {:zrange, "z", 0, 1, false},
      {:zcard, "z"},
      {:zscore, "z", "a"},
      {:zrangebyscore, "z", 1.0, :pos_inf, true},
      {:zrank, "z", "a"},
      {:zrevrank, "z", "a"},
      {:zfirst, "z", 1},
      {:zlast, "z", 1},
      {:znext, "z", "a", 1},
      {:zprev, "z", "b", 1},
      {:scard, "k"},
      {:lrange, "l", :invalid, 1},
      {:zscore, "absent", "a"}
    ]

    for db <- [3, 0] do
      {:ok, results} = V.read_tx(handle, db, commands)

      for {command, expected} <- Enum.zip(commands, results), source <- [id, handle] do
        [name | args] = Tuple.to_list(command)
        assert apply(V, name, [source, db | args]) == expected, inspect(command)
      end
    end
  end

  test "fast reads preserve result shapes, errors and command order" do
    id = make_ref()
    {:ok, state} = Storage.init(id, :redis)
    value = :binary.copy(<<0, 255>>, 2048)
    ready = snapshot(state, value)
    {:ok, handle} = V.handle(id)

    for source <- [id, handle] do
      assert {:ok, ^value} = V.get(source, 3, "k")
      assert {:ok, nil} = V.get(source, 0, "k")
      assert {:ok, [^value, nil, ^value]} = V.hmget(source, 3, "h", ["f", "missing", "f"])
      assert {:ok, [nil]} = V.hmget(source, 3, "absent", ["f"])
      assert {:ok, []} = V.hmget(source, 3, "h", [])
      assert {:error, _} = V.hmget(source, 3, "h", ["f", 1])
      assert {:error, _} = V.get(source, 3, :invalid)
      assert {:error, _} = V.hget(source, 3, "k", "f")
      assert {:ok, true} = V.hexists(source, 3, "h", "f")
      assert {:ok, 1} = V.hlen(source, 3, "h")
      assert {:ok, ["f"]} = V.hkeys(source, 3, "h")
      assert {:ok, []} = V.read_tx(source, 3, [])

      assert {:ok, [{:ok, ^value}, {:error, _}, {:ok, nil}, {:ok, [^value]}]} =
               V.read_tx(source, 3, [
                 {:get, "k"},
                 {:get, "h"},
                 {:hget, "h", "x"},
                 {:hmget, "h", ["f"]}
               ])

      assert {:ok, ^value} = V.read_tx(source, 3, "return ts.get('k')")
    end

    assert [{:error, _}] = TS.tx(ready.ts_storage, [{3, {:set, "invalid"}}], true)
    assert {:error, :diverged} = V.get(handle, 3, "k")
    assert {:error, :diverged} = V.read_tx(handle, 3, [{:get, "k"}])
  end

  test "a replacement can register before the registry handles the old owner's DOWN" do
    id = make_ref()
    owner = spawn(fn -> Process.sleep(:infinity) end)
    old = TS.create()
    fill(old, "old")

    registration = fn pid, storage ->
      %Vdr.Handle{
        pid: pid,
        callback_module: Storage,
        handle_state: %{pid: pid, ts_storage: storage, ready: true}
      }
    end

    :ok = Registry.register(owner, id, registration.(owner, old))
    {:ok, handle} = V.handle(id)
    replacement = TS.create()
    fill(replacement, "new")
    :sys.suspend(Registry)

    request =
      try do
        request =
          :gen_server.send_request(
            Registry,
            {:register, self(), id, registration.(self(), replacement)}
          )

        Process.exit(owner, :kill)

        assert_within 1000 do
          assert {:error, :not_connected} = V.get(handle, 3, "k")
        end

        request
      after
        :sys.resume(Registry)
      end

    assert {:reply, :ok} = :gen_server.receive_response(request, 1000)
    assert {:ok, "new"} = V.get(handle, 3, "k")
  end

  test "returned large binaries survive writes, deletion and snapshot retirement" do
    id = make_ref()
    {:ok, state} = Storage.init(id, :redis)
    original = :binary.copy("a", 16_384)
    ready = snapshot(state, original)
    {:ok, handle} = V.handle(id)
    {:ok, string} = V.get(handle, 3, "k")
    {:ok, [field]} = V.hmget(handle, 3, "h", ["f"])

    assert [{:ok, _}, {:ok, _}] =
             TS.tx(ready.ts_storage, [
               {3, {:append, "k", "changed"}},
               {3, {:hdel, "h", ["f"]}}
             ])

    assert {:ok, nil} = V.hget(handle, 3, "h", "f")
    snapshot(ready, "next")
    :erlang.garbage_collect()
    assert {:ok, "next"} = V.get(handle, 3, "k")
    assert string == original
    assert field == original
  end

  test "concurrent readers never mix versions within one command list" do
    id = make_ref()
    {:ok, state} = Storage.init(id, :redis)
    ready = snapshot(state, "0")
    {:ok, handle} = V.handle(id)
    commands = List.duplicate([{:get, "k"}, {:hget, "h", "f"}], 12) |> List.flatten()

    readers =
      for _ <- 1..4 do
        Task.async(fn ->
          for _ <- 1..500 do
            assert {:ok, [{:ok, value} | _] = results} = V.read_tx(handle, 3, commands)
            assert results == List.duplicate({:ok, value}, length(commands))
            assert {:ok, _} = V.get(handle, 3, "k")
          end
        end)
      end

    Enum.reduce(1..100, ready, fn i, current ->
      value = Integer.to_string(i)

      if rem(i, 10) == 0 do
        snapshot(current, value)
      else
        fill(current.ts_storage, value)
        current
      end
    end)

    Task.await_many(readers)
  end
end
