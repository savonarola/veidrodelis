defmodule Veidrodelis.StagedWritesTest do
  use ExUnit.Case, async: true
  alias Veidrodelis, as: V

  test "plain and scripted batches stay ordered while Lua readers run" do
    {:ok, store} = V.standalone_storage(commit_interval: 0)
    {:ok, read} = V.lua_load(store, "return ts.get('n')")
    {:ok, write} = V.lua_load(store, "return ts.incr('n')")
    assert {:ok, true} = V.set(store, 0, "n", "0")

    readers =
      for _ <- 1..4 do
        Task.async(fn ->
          Enum.reduce(1..500, 0, fn _, previous ->
            assert {:ok, value} = V.read_tx(store, 0, read)
            current = String.to_integer(value)
            assert current >= previous
            current
          end)
        end)
      end

    for i <- 1..50 do
      {:ok, plain} = V.write_async(store, 0, {:incr, "n"})
      assert :ok = V.await(plain)
      assert V.result(plain) == {:ok, 3 * i - 2}
      script = if rem(i, 2) == 0, do: write, else: "return ts.incr('n')"
      {:ok, scripted} = V.write_tx_async(store, 0, script)
      {:ok, last} = V.write_async(store, 0, {:incr, "n"})
      assert :ok = V.await(last)
      assert V.result(scripted) == {:ok, 3 * i - 1}
      assert V.result(last) == {:ok, 3 * i}
    end

    Task.await_many(readers)
  end

  test "awaiting only the last ticket covers earlier errors, transactions and Lua" do
    {:ok, store} = V.standalone_storage(commit_interval: 30)
    {:ok, script} = V.lua_load(store, "return ts.incr('n')")
    {:ok, first} = V.write_async(store, 0, {:set, "n", "1"})
    {:ok, failed} = V.write_async(store, 0, {:sadd, "n", ["x"]})
    {:ok, tx} = V.write_tx_async(store, 0, [{:incr, "n"}, {:incr, "n"}])
    {:ok, last} = V.write_tx_async(store, 0, script)
    refute V.committed?(last)
    assert :pending = V.result(first)
    assert {:ok, nil} = V.get(store, 0, "n")
    assert :ok = V.await(last)
    assert {:ok, "4"} = V.get(store, 0, "n")
    assert :ok = V.await(first)
    assert {:ok, true} = V.result(first)
    assert {:error, _} = V.result(failed)
    assert {:ok, [{:ok, 2}, {:ok, 3}]} = V.result(tx)
    assert {:ok, 4} = V.result(last)
    assert {:ok, 4} = V.result(last)
  end

  test "a producer can exit without retaining a ticket or waiting" do
    {:ok, store} = V.standalone_storage()

    Task.await(
      Task.async(fn ->
        {:ok, _} = V.write_async(store, 0, {:set, "k", :binary.copy("a", 8192)})
        :ok
      end)
    )

    eventually(fn -> V.get(store, 0, "k") == {:ok, :binary.copy("a", 8192)} end)
  end

  test "a full queue drains before an oversized transaction and a new isolated write" do
    {:ok, store} = V.standalone_storage(commit_interval: 100)
    for _ <- 1..4097, do: assert({:ok, _} = V.write_async(store, 0, {:incr, "n"}))
    {:ok, batch} = V.write_tx_async(store, 0, List.duplicate({:incr, "n"}, 8192))
    {:ok, last} = V.write_async(store, 0, {:incr, "n"})
    assert :ok = V.await(last)
    assert V.committed?(batch)
    assert {:ok, 12290} = V.result(last)
  end

  test "concurrent producers receive their own results across commits" do
    {:ok, store} = V.standalone_storage(commit_interval: 0)

    tasks =
      for _ <- 1..8 do
        Task.async(fn ->
          tickets =
            for _ <- 1..500 do
              {:ok, ticket} = V.write_async(store, 0, {:incr, "n"})
              ticket
            end

          :ok = V.await(List.last(tickets))
          results = Enum.map(tickets, &V.result/1)
          assert results == Enum.sort(results)
          results
        end)
      end

    assert tasks |> Task.await_many() |> List.flatten() |> Enum.sort() ==
             Enum.map(1..4000, &{:ok, &1})
  end

  test "retained tickets survive collection of the store and committer" do
    ticket =
      Task.await(
        Task.async(fn ->
          {:ok, store} = V.standalone_storage()
          {:ok, ticket} = V.write_async(store, 0, {:incr, "n"})
          ticket
        end)
      )

    {pid, _, _} = ticket
    ref = Process.monitor(pid)
    assert_receive {:DOWN, ^ref, :process, ^pid, _}, 2000
    assert :ok = V.await(ticket)
    assert {:ok, 1} = V.result(ticket)
  end

  test "committer failure releases waiters and rejects further writes" do
    {:ok, store} = V.standalone_storage(commit_interval: 5000)
    {:ok, {pid, _, _} = ticket} = V.write_async(store, 0, {:incr, "n"})
    waiter = Task.async(fn -> V.await(ticket) end)
    Process.exit(pid, :kill)
    assert {:error, :committer_down} = Task.await(waiter)
    assert {:error, :committer_down} = V.incr(store, 0, "n")
  end

  test "rejects invalid intervals and replica writes" do
    assert_raise ArgumentError, fn -> V.standalone_storage(commit_interval: -1) end
    assert {:error, :read_only} = V.write_async(:replica, 0, {:incr, "n"})
    assert {:error, :read_only} = V.write_tx_async(:replica, 0, [])
  end

  defp eventually(check, attempts \\ 100)
  defp eventually(check, 0), do: assert(check.())

  defp eventually(check, attempts) do
    unless check.() do
      Process.sleep(5)
      eventually(check, attempts - 1)
    end
  end
end
