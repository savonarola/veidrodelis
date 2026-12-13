defmodule Veidrodelis.StandaloneTest do
  use ExUnit.Case, async: true
  alias Veidrodelis, as: V

  setup do
    {:ok, store} = V.standalone_storage()
    %{s: store}
  end

  test "shares storage across processes and isolates databases", %{s: s} do
    assert {:ok, true} = V.setnx(s, 1, "n", "0")
    assert {:ok, false} = V.setnx(s, 1, "n", "99")
    tasks = for _ <- 1..8, do: Task.async(fn -> for _ <- 1..100, do: V.incr(s, 1, "n") end)
    results = tasks |> Task.await_many() |> List.flatten() |> Enum.sort()
    assert results == Enum.map(1..800, &{:ok, &1})
    assert {:ok, 799} = V.incrby(s, 1, "n", -1)
    assert {:ok, "799"} = V.get(s, 1, "n")
    assert {:ok, nil} = V.get(s, 0, "n")
    assert {:ok, 1} = V.del(s, 1, "n")
    assert {:ok, 0} = V.del(s, 1, "n")
  end

  test "updates preserve previously returned binaries and reject counter overflow", %{s: s} do
    old = :binary.copy(<<255>>, 10_000)
    assert {:ok, true} = V.set(s, 0, "k", old)
    assert {:ok, saved} = V.get(s, 0, "k")
    assert {:ok, true} = V.set(s, 0, "k", "9223372036854775807")
    assert saved == old
    assert {:error, _} = V.incr(s, 0, "k")
    assert {:ok, "9223372036854775807"} = V.get(s, 0, "k")
  end

  test "returns insertion counts, removal counts, lengths and removed values", %{s: s} do
    assert {:ok, 1} = V.hset(s, 0, "h", "f", "1")
    assert {:ok, 0} = V.hset(s, 0, "h", "f", "2")
    assert {:ok, 5} = V.hincrby(s, 0, "h", "f", 3)
    assert {:ok, 1} = V.hdel(s, 0, "h", ["f", "f"])
    assert {:ok, 2} = V.sadd(s, 0, "s", ["a", "a", "b"])
    assert {:ok, 1} = V.srem(s, 0, "s", ["b", "b"])
    assert {:ok, 2} = V.lpush(s, 0, "l", ["a", "b"])
    assert {:ok, 3} = V.rpush(s, 0, "l", [<<0, 255>>])
    assert {:ok, "b"} = V.lpop(s, 0, "l")
    assert {:ok, <<0, 255>>} = V.rpop(s, 0, "l")
    assert {:ok, "a"} = V.rpop(s, 0, "l")
    assert {:ok, nil} = V.lpop(s, 0, "l")
    assert {:ok, 2} = V.zadd(s, 0, "z", [{1, "a"}, {2.5, "b"}])
    assert {:ok, 0} = V.zadd(s, 0, "z", [{3, "a"}])
    assert {:ok, 3.0} = V.zscore(s, 0, "z", "a")
    assert {:ok, 1} = V.zrem(s, 0, "z", ["b", "b"])
  end

  test "a batch runs once in order and reports individual errors", %{s: s} do
    assert {:ok, []} = V.write_tx(s, 0, [])

    assert {:ok, [{:ok, 1}, {:error, _}, {:error, _}, {:ok, 2}]} =
             V.write_tx(s, 0, [{:incr, "n"}, {:sadd, "n", ["a"]}, {:bad}, {:incr, "n"}])

    assert {:ok, [{:ok, "2"}]} = V.read_tx(s, 0, [{:get, "n"}])
    assert {:ok, results} = V.write_tx(s, 0, List.duplicate({:incr, "n"}, 100))
    assert results == Enum.map(3..102, &{:ok, &1})
  end

  test "single-item writes preserve results when a later command requires fallback", %{s: s} do
    commands = [
      {:decr, "n"},
      {:decrby, "n", -3},
      {:hsetnx, "h", "f", "1"},
      {:hsetnx, "h", "f", "2"},
      {:hdel, "h", ["f"]},
      {:sadd, "s", ["m"]},
      {:srem, "s", ["m"]},
      {:unlink, "h"}
    ]

    expected = Enum.map([-1, 2, true, false, 1, 1, 1, 0], &{:ok, &1})
    assert {:ok, ^expected} = V.write_tx(s, 0, commands)

    fallback = commands ++ [{:sadd, "s", ["a", "b"]}, {:decrby, "n", -9_223_372_036_854_775_808}]
    assert {:ok, results} = V.write_tx(s, 1, fallback)
    assert results == expected ++ [{:ok, 2}, {:error, "decrement would overflow"}]
    assert {:ok, "2"} = V.get(s, 1, "n")
  end

  test "compiled scripts read their writes only under write_tx", %{s: s} do
    {:ok, script} =
      V.lua_load(s, """
      if not ts.get('n') then ts.set('n', '0') end
      ts.incr('n')
      return ts.get('n')
      """)

    assert {:ok, "1"} = V.write_tx(s, 3, script)
    assert {:error, _} = V.read_tx(s, 3, script)
    assert {:ok, "2"} = V.write_tx(s, 3, script)
    assert {:error, _} = V.write_tx(s, 3, "ts.incrby('n', 3); error('stop')")
    assert {:error, _} = V.read_tx(s, 3, "return ts.del('n')")
    assert {:ok, "5"} = V.read_tx(s, 3, "return ts.get('n')")
    assert {:ok, nil} = V.get(s, 0, "n")
    assert {:error, :read_only} = V.write_tx(:replica, 0, script)
    assert {:error, :read_only} = V.set(:replica, 0, "n", "1")
  end

  test "concurrent batches and scripts cannot interleave", %{s: s} do
    {:ok, script} = V.lua_load(s, "local a=ts.incr('n'); return {a, ts.incr('n')}")

    tasks =
      for i <- 1..8 do
        Task.async(fn ->
          for _ <- 1..50 do
            if rem(i, 2) == 0 do
              {:ok, [{:ok, a}, {:ok, b}]} = V.write_tx(s, 0, [{:incr, "n"}, {:incr, "n"}])
              [a, b]
            else
              {:ok, pair} = V.write_tx(s, 0, script)
              pair
            end
          end
        end)
      end

    assert tasks |> Task.await_many() |> Enum.concat() |> Enum.sort() ==
             Enum.chunk_every(1..800, 2)
  end

  test "rejects malformed lists before changing data", %{s: s} do
    assert {:error, _} = V.write_tx(s, 0, [{:incr, "n"} | :bad])
    assert {:ok, nil} = V.get(s, 0, "n")
    assert {:error, _} = V.sadd(s, 0, "s", ["v" | :bad])
    assert {:error, _} = V.zadd(s, 0, "z", [{1, "a"}, {:bad, "b"}])
    assert {:ok, 0} = V.zcard(s, 0, "z")
  end

  test "Lua collection writes return native values", %{s: s} do
    assert {:ok, [true, false, 1, 1, 4, 1, 2, 1, 1, 2, "a", "b", 1, 1]} =
             V.write_tx(s, 0, """
             return {ts.setnx('k','v'), ts.setnx('k','w'), ts.del('k'),
               ts.hset('h','f','3'), ts.hincrby('h','f',1), ts.hdel('h',{'f'}),
               ts.sadd('s',{'a','b'}), ts.srem('s',{'a'}),
               ts.lpush('l',{'a'}), ts.rpush('l',{'b'}), ts.lpop('l'), ts.rpop('l'),
               ts.zadd('z',{{1.5,'a'}}), ts.zrem('z',{'a'})}
             """)
  end
end
