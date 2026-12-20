defmodule Veidrodelis.DatabaseLocksTest do
  use ExUnit.Case, async: true
  alias Veidrodelis, as: V
  alias Vdr.TS

  test "build a replacement hash across commits and publish it once" do
    {:ok, store} = V.standalone_storage(commit_interval: 0)

    for {live, staging} <- [{0, 1}, {15, 16}, {17, 100_000}] do
      {:ok, 1} = V.hset(store, live, "prices", "old", "1")

      for i <- 1..50 do
        {:ok, 1} = V.hset(store, staging, "prices", to_string(i), "2")
        assert {:ok, 1} = V.hlen(store, live, "prices")
        assert {:ok, "1"} = V.hget(store, live, "prices", "old")
      end

      assert {:ok, false} = V.move(store, staging, "prices", live)
      assert {:ok, true} = V.move(store, staging, "prices", live, true)
      assert {:ok, 50} = V.hlen(store, live, "prices")
      assert {:ok, nil} = V.hget(store, live, "prices", "old")
      assert {:ok, 0} = V.hlen(store, staging, "prices")
    end
  end

  test "a mixed batch preserves epoch order, COPY, MOVE and SWAPDB destinations" do
    {:ok, s} = V.standalone_storage(commit_interval: 10)
    {:ok, first} = V.write_async(s, 100, {:set, "a", "1"})
    {:ok, copy} = V.write_async(s, 100, {:copy, "a", "b", true, 0})
    {:ok, tx} = V.write_tx_async(s, 0, [{:incr, "b"}, {:move_key, "b", 20}])
    {:ok, last} = V.write_tx_async(s, 7, [{:swapdb, 20, 200}])
    assert :ok = V.await(last)
    assert V.committed?(first)
    assert {:ok, true} = V.result(copy)
    assert {:ok, [ok: 2, ok: true]} = V.result(tx)
    assert {:ok, "1"} = V.get(s, 100, "a")
    assert {:ok, "2"} = V.get(s, 200, "b")
    for db <- [0, 7, 20], do: assert({:ok, nil} = V.get(s, db, "b"))
  end

  test "Lua creates a dynamic database and FLUSHALL clears all slots" do
    {:ok, s} = V.standalone_storage(commit_interval: 0)
    {:ok, true} = V.set(s, 0, "target", "123")
    {:ok, true} = V.write_tx(s, 0, "return ts.copy('target','k',true,tonumber(ts.get('target')))")
    assert {:ok, "123"} = V.get(s, 123, "k")
    assert {:ok, true} = V.move(s, 123, "k", 17)
    assert {:ok, "123"} = V.read_tx(s, 17, "return ts.get('k')")
    assert {:ok, true} = V.flushdb(s, 17)
    assert {:ok, "123"} = V.get(s, 0, "target")
    assert {:ok, true} = V.set(s, 17, "k", "again")
    assert {:ok, true} = V.flushall(s)
    assert {:ok, nil} = V.get(s, 0, "target")
    assert {:ok, nil} = V.get(s, 17, "k")
  end

  test "replication batches lock all selected and destination databases" do
    store = TS.create()

    commands = [
      {0, {:set, "a", "old"}},
      {100, {:set, "a", "new"}},
      {100, {:copy, "a", "b", true, 20}},
      {100, {:move_key, "a", 0}},
      {0, {:swapdb, 20, 200}}
    ]

    assert {:ok, ticket, false} = TS.stage(store, 0, commands, true)
    assert 1 = TS.commit(store)
    assert :ok = TS.ticket_result(ticket)
    assert {:ok, "new"} = TS.get(store, 0, "a")
    assert {:ok, "new"} = TS.get(store, 200, "b")
    assert {:ok, nil} = TS.get(store, 100, "a")
    assert [{:error, _}] = TS.tx(store, [{17, {:set, "bad"}}], true)
    assert {:error, :diverged} = TS.get(store, 0, "a")
    assert {:error, :diverged} = TS.get(store, 777, "missing")
  end

  test "opposite database orders in concurrent native batches complete atomically" do
    store = TS.create()

    tasks =
      for {a, b} <- [{0, 18}, {18, 0}] do
        Task.async(fn ->
          for _ <- 1..100 do
            assert [{:ok, _}, {:ok, _}] = TS.tx(store, [{a, {:incr, "n"}}, {b, {:incr, "n"}}])
          end
        end)
      end

    Task.await_many(tasks)
    for db <- [0, 18], do: assert({:ok, "200"} = TS.get(store, db, "n"))
  end
end
