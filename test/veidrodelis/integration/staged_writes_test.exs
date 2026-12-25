defmodule Veidrodelis.StagedWritesTest do
  use ExUnit.Case, async: true
  alias Veidrodelis, as: V

  test "queued commands and lists preserve scalar results and errors in order" do
    {:ok, store} = V.standalone_storage()
    field = <<0, 255>>

    commands = [
      {:set, "", "2"},
      {:setnx, "", "ignored"},
      {:incr, ""},
      {:decr, ""},
      {:incrby, "", -5},
      {:decrby, "", -10},
      {:hset, "h", field, "9"},
      {:hsetnx, "h", field, "0"},
      {:hincrby, "h", field, -1},
      {:hdel, "h", [field]},
      {:sadd, "s", [""]},
      {:sadd, "s", [""]},
      {:srem, "s", [""]},
      {:del, ""},
      {:unlink, ""},
      {:set, "n", "9223372036854775807"},
      {:incr, "n"},
      {:decr, "n"}
    ]

    expected =
      Enum.map([true, false, 3, 2, -3, 7, 1, false, 8, 1, 1, 0, 1, 1, 0, true], &{:ok, &1}) ++
        [{:error, "increment would overflow"}, {:ok, 9_223_372_036_854_775_806}]

    tickets =
      for cmd <- commands do
        {:ok, ticket} = V.write_async(store, 1, cmd)
        ticket
      end

    {:ok, batch} = V.write_tx_async(store, 2, commands)
    assert :ok = V.await(batch)
    assert Enum.map(tickets, &V.result/1) == expected
    assert {:ok, ^expected} = V.result(batch)
    assert {:ok, ^expected} = V.result(batch)
  end

  test "queued lists retain their shape and fall back without replaying a prefix" do
    {:ok, store} = V.standalone_storage()
    {:ok, empty} = V.write_tx_async(store, 0, [])
    {:ok, one} = V.write_tx_async(store, 0, [{:incr, "n"}])
    large = :binary.copy("x", 8192)

    for {middle, expected} <- [
          {{:set, "k", large}, {:ok, true}},
          {{:sadd, "s", ["a", "b"]}, {:ok, 2}},
          {{:incrby, "n", :bad}, {:error, "invalid write command or arguments"}}
        ] do
      {:ok, ticket} = V.write_tx_async(store, 0, [{:incr, "n"}, middle, {:incr, "n"}])
      assert :ok = V.await(ticket)
      assert {:ok, [{:ok, before}, result, {:ok, after_value}]} = V.result(ticket)
      assert after_value == before + 1
      assert result == expected
    end

    assert {:ok, []} = V.result(empty)
    assert {:ok, [ok: 1]} = V.result(one)
    assert {:ok, "7"} = V.get(store, 0, "n")
    assert {:ok, ^large} = V.get(store, 0, "k")
    assert {:ok, ["a", "b"]} = V.smembers(store, 0, "s")
  end

  test "queued writes preserve values and counts across the packing limits" do
    {:ok, store} = V.standalone_storage()

    for size <- [192, 193] do
      value = :binary.copy("x", size - 1)
      {:ok, ticket} = V.write_async(store, 0, {:set, "k", value})
      assert :ok = V.await(ticket)
      assert {:ok, true} = V.result(ticket)
      assert {:ok, ^value} = V.get(store, 0, "k")
    end

    for size <- [64, 65] do
      value = :binary.copy("x", size - 1)
      commands = for i <- 1..255, do: {:incr, <<i>>}
      {:ok, ticket} = V.write_tx_async(store, size, commands ++ [{:set, <<0>>, value}])
      assert :ok = V.await(ticket)
      assert V.result(ticket) == {:ok, List.duplicate({:ok, 1}, 255) ++ [ok: true]}
      assert {:ok, ^value} = V.get(store, size, <<0>>)
    end
  end

  test "queued arguments survive buffer growth and producer exit at the batch limits" do
    {:ok, store} = V.standalone_storage(commit_interval: 10)

    for count <- [256, 257], bytes <- [64, 192] do
      copies = div(bytes - 2, 2)

      ticket =
        Task.await(
          Task.async(fn ->
            commands = for i <- 1..count, do: {:set, <<i::16>>, :binary.copy(<<i::16>>, copies)}
            {:ok, ticket} = V.write_tx_async(store, count, commands)
            ticket
          end)
        )

      assert :ok = V.await(ticket)
      assert V.result(ticket) == {:ok, List.duplicate({:ok, true}, count)}

      for i <- 1..count do
        assert V.get(store, count, <<i::16>>) == {:ok, :binary.copy(<<i::16>>, copies)}
      end
    end
  end

  test "repeated commands execute separately and their replies outlive the store" do
    ticket =
      Task.await(
        Task.async(fn ->
          {:ok, store} = V.standalone_storage()
          commands = List.duplicate({:incr, "n"}, 64) ++ [{:incr, "m"}]
          {:ok, ticket} = V.write_tx_async(store, 0, commands)
          ticket
        end)
      )

    {pid, _, _} = ticket
    ref = Process.monitor(pid)
    assert_receive {:DOWN, ^ref, :process, ^pid, _}, 2000
    assert :ok = V.await(ticket)
    expected = Enum.map(1..64, &{:ok, &1}) ++ [{:ok, 1}]
    assert {:ok, ^expected} = V.result(ticket)
  end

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
