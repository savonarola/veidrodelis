defmodule OrderedTuples do
  @moduledoc """
  Run `mix do compile --force + run benchmark/ordered_tuples.exs`.
  For concurrent ETS comparisons, run `mix run benchmark/concurrent_matches.exs`.
  GROUPS controls the number of prefixes. ROWS controls rows per prefix.
  Each row repeats the group at the end so a scan can return identical bindings.
  """
  alias Veidrodelis, as: V
  alias Vdr.Tuple, as: T

  def run do
    groups = String.to_integer(System.get_env("GROUPS", "1000"))
    rows = String.to_integer(System.get_env("ROWS", "100"))
    true = groups > 0 and rows > 0
    {:ok, store} = V.standalone_storage()
    table = :ets.new(:terms, [:ordered_set])
    ids = Enum.sort(for i <- 1..rows, do: Integer.to_string(i))

    for i <- 1..groups do
      group = Integer.to_string(i)
      terms = Enum.map(ids, &{group, &1, group})
      true = :ets.insert(table, Enum.map(terms, &{&1}))
      packed = Enum.map(terms, &T.pack/1)
      {:ok, ^rows} = V.sadd(store, 0, "s", packed)
      {:ok, ^rows} = V.hset(store, 0, "h", Enum.map(packed, &{&1, "v"}))
      {:ok, ^rows} = V.zadd(store, 0, "z", Enum.map(packed, &{1, &1}))
      {:ok, _} = V.rpush(store, 0, "l", packed)
    end

    key = Integer.to_string(div(groups + 1, 2))
    prefix = T.pack({key})
    pattern = {key, :"$1", :_}
    expected = Enum.map(ids, &[&1])
    tuple = {key, {"a", "b\0c"}}
    bytes = T.pack(tuple)
    IO.puts("#{groups * rows} objects per collection, #{rows} results, median µs/op")
    measure("pack nested tuple", bytes, fn -> T.pack(tuple) end)
    measure("unpack nested tuple", tuple, fn -> T.unpack(bytes) end)
    terms = Enum.map(ids, &{key, &1, key})

    measure("set raw prefix", {:ok, Enum.map(terms, &T.pack/1)}, fn ->
      V.all(V.sscan(store, 0, "s", prefix: prefix))
    end)

    measure("set typed prefix", {:ok, terms}, fn ->
      V.all(V.sscan(store, 0, "s", encoding: :tuple, prefix: {key}))
    end)

    measure("ETS ordered_set match", expected, fn -> :ets.match(table, {pattern}) end)

    measure("set indexed match", {:ok, expected}, fn ->
      V.all(V.sscan(store, 0, "s", encoding: :tuple, match: pattern))
    end)

    measure("hash indexed match", {:ok, expected}, fn ->
      V.all(V.hscan(store, 0, "h", encoding: {:tuple, :binary}, match: {pattern, :_}))
    end)

    measure("zset indexed match", {:ok, expected}, fn ->
      V.all(V.zscan(store, 0, "z", encoding: :tuple, match: {pattern, :_}))
    end)

    full = V.sscan(store, 0, "s", encoding: :tuple, match: {:_, :"$1", key})
    measure("set full match", {:ok, expected}, fn -> V.all(full) end)
    measure("set atomic full match", {:ok, expected}, fn -> V.all(full, limit: :infinity) end)

    measure("list full match", {:ok, expected}, fn ->
      V.all(V.lscan(store, 0, "l", encoding: :tuple, match: pattern))
    end)
  end

  defp measure(label, expected, fun) do
    ^expected = fun.()
    {time, _} = :timer.tc(fun)
    n = max(1, div(50_000, max(time, 1)))

    samples =
      for _ <- 1..5 do
        {us, _} =
          :timer.tc(fn ->
            for _ <- 1..n, reduce: nil do
              _ -> fun.()
            end
          end)

        us / n
      end

    median = samples |> Enum.sort() |> Enum.at(2)
    IO.puts("#{String.pad_trailing(label, 25)} #{Float.round(median, 3)}")
  end
end

OrderedTuples.run()
