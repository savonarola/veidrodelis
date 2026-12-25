defmodule Veidrodelis.SynchronousWritesTest do
  use ExUnit.Case, async: true
  alias Veidrodelis, as: V
  alias Vdr.TS

  test "concurrent readers see both keys at the same committed version" do
    {:ok, store} = V.standalone_storage(commit_interval: 0)
    {:ok, _} = V.write_tx(store, 0, [{:set, "a", "0"}, {:set, "b", "0"}])
    writes = [{:incr, "a"}, {:incr, "b"}]
    reads = [{:get, "a"}, {:get, "b"}]
    parent = self()

    start = fn ->
      send(parent, :ready)

      receive do
        :go -> :ok
      end
    end

    readers =
      for _ <- 1..16 do
        Task.async(fn ->
          start.()

          Enum.reduce(1..2000, 0, fn _, previous ->
            assert {:ok, [{:ok, a}, {:ok, a}]} = V.read_tx(store, 0, reads)
            current = String.to_integer(a)
            assert current >= previous
            current
          end)
        end)
      end

    writers =
      for mode <- [:sync, :async, :sync, :async] do
        Task.async(fn ->
          start.()

          for _ <- 1..250 do
            result =
              case mode do
                :sync ->
                  V.write_tx(store, 0, writes)

                :async ->
                  {:ok, ticket} = V.write_tx_async(store, 0, writes)
                  :ok = V.await(ticket)
                  V.result(ticket)
              end

            assert {:ok, [ok: n, ok: n]} = result
            n
          end
        end)
      end

    tasks = readers ++ writers
    for _ <- tasks, do: assert_receive(:ready, 5000)
    for task <- tasks, do: send(task.pid, :go)

    assert writers |> Task.await_many(15_000) |> List.flatten() |> Enum.sort() ==
             Enum.to_list(1..1000)

    Task.await_many(readers, 15_000)
    assert {:ok, [ok: "1000", ok: "1000"]} = V.read_tx(store, 0, reads)
  end

  test "small synchronous commands and transactions need no queued commit" do
    for interval <- [0, 1] do
      {:ok, store} = V.standalone_storage(commit_interval: interval)
      {:ok, true} = V.set(store, 0, "n", "0")
      {:ok, 1} = V.incr(store, 0, "n")
      {:ok, results} = V.write_tx(store, 0, List.duplicate({:incr, "n"}, 8))
      assert results == Enum.map(2..9, &{:ok, &1})

      assert {:ok, [ok: true, error: _, ok: 10]} =
               V.write_tx(store, 0, [{:set, "bad", "x"}, {:incr, "bad"}, {:incr, "n"}])

      assert {0, 0, 0} = TS.take_commit_stats(V.read_source(store))
      {:ok, ticket} = V.write_async(store, 0, {:incr, "n"})
      assert :ok = V.await(ticket)
      assert {:ok, 11} = V.result(ticket)
      assert {1, 1, 1} = TS.take_commit_stats(V.read_source(store))
    end
  end

  test "fallback checks the entire transaction before applying any command" do
    {:ok, store} = V.standalone_storage(commit_interval: 0)
    native = V.read_source(store)
    large = :binary.copy("0", 4097)

    assert {:ok, [ok: 1, ok: true]} =
             V.write_tx(store, 0, [{:incr, "n"}, {:set, "large", large}])

    assert {:ok, [ok: 2, ok: true]} =
             V.write_tx(store, 0, [{:incr, "n"}, {:copy, "large", "other"}])

    assert {:ok, results} = V.write_tx(store, 0, List.duplicate({:incr, "n"}, 9))
    assert results == Enum.map(3..11, &{:ok, &1})
    assert {:ok, 1} = V.incr(store, 0, "large")
    assert {:ok, ^large} = V.get(store, 0, "other")
    assert {4, 14, 9} = TS.take_commit_stats(native)
  end

  test "a synchronous write cannot pass an earlier ticket" do
    {:ok, store} = V.standalone_storage(commit_interval: 20)
    {:ok, ticket} = V.write_async(store, 0, {:set, "n", "41"})
    assert {:ok, 42} = V.incr(store, 0, "n")
    assert {:ok, true} = V.result(ticket)
  end

  test "mixed producers get exactly one result per increment and readers see whole transactions" do
    {:ok, store} = V.standalone_storage(commit_interval: 0)
    {:ok, true} = V.set(store, 0, "n", "0")
    pair = [{:incr, "n"}, {:incr, "n"}]

    reader =
      Task.async(fn ->
        for _ <- 1..2000 do
          {:ok, n} = V.get(store, 0, "n")
          assert rem(String.to_integer(n), 2) == 0
        end
      end)

    writers =
      for _ <- 1..4 do
        Task.async(fn ->
          for _ <- 1..100 do
            {:ok, ticket} = V.write_tx_async(store, 0, pair)
            {:ok, [ok: c, ok: d]} = V.write_tx(store, 0, pair)
            {:ok, [ok: a, ok: b]} = V.result(ticket)
            {:ok, [ok: e, ok: f]} = V.write_tx(store, 0, pair)
            assert b == a + 1 and d == c + 1 and f == e + 1
            assert b < c and d < e
            [a, b, c, d, e, f]
          end
        end)
      end

    assert writers |> Task.await_many() |> List.flatten() |> Enum.sort() == Enum.to_list(1..2400)
    Task.await(reader)
  end

  test "an idle store rejects direct writes after committer failure" do
    {:ok, store} = V.standalone_storage(commit_interval: 0)
    {:ok, {pid, _, _} = ticket} = V.write_async(store, 0, {:incr, "n"})
    :ok = V.await(ticket)
    monitor = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^monitor, :process, ^pid, _}
    assert {:error, :committer_down} = V.incr(store, 0, "n")
    assert {:ok, "1"} = V.get(store, 0, "n")
  end
end
