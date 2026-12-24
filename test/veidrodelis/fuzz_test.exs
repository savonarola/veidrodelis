defmodule Veidrodelis.FuzzTest do
  use ExUnit.Case, async: false
  use CommandMatchers

  @templates [
    ~w(SET k v),
    ~w(MSET k v o n),
    ~w(MSETEX 2 k v o n),
    ~w(APPEND k v),
    ~w(SETRANGE k n v),
    ~w(SETBIT k n 1),
    ~w(BITOP XOR d k o),
    ~w(BITFIELD k SET i4 1 n OVERFLOW SAT INCRBY u3 #2 1),
    ~w(INCR k),
    ~w(INCRBY k n),
    ~w(DECR k),
    ~w(DECRBY k n),
    ~w(SETNX k v),
    ~w(MSETNX k v o n),
    ~w(LPUSH k v),
    ~w(RPUSH k v),
    ~w(LPUSHX k v),
    ~w(RPUSHX k v),
    ~w(LPOP k n),
    ~w(LPOP k),
    ~w(RPOP k n),
    ~w(LREM k n v),
    ~w(LTRIM k n m),
    ~w(LSET k n v),
    ~w(LINSERT k BEFORE v n),
    ~w(RPOPLPUSH k o),
    ~w(LMOVE k o LEFT RIGHT),
    ~w(SADD k v),
    ~w(SREM k v),
    ~w(SMOVE k o v),
    ~w(SINTERSTORE d k o),
    ~w(SUNIONSTORE d k o),
    ~w(SDIFFSTORE d k o),
    ~w(ZADD k s v),
    ~w(ZADD k NX s v),
    ~w(ZADD k XX GT s v),
    ~w(ZINCRBY k s v),
    ~w(ZREM k v),
    ~w(ZPOPMAX k n),
    ~w(ZPOPMAX k),
    ~w(ZPOPMIN k n),
    ~w(ZREMRANGEBYRANK k n m),
    ~w(ZREMRANGEBYSCORE k bound +inf),
    ~w(ZREMRANGEBYLEX k - +),
    ~w(ZRANGESTORE d k n m),
    ~w(ZRANGESTORE d k +inf -inf BYSCORE REV LIMIT 0 -1),
    ~w(ZRANGESTORE d k + - BYLEX REV LIMIT 1 4),
    ~w(ZUNIONSTORE d 2 k o WEIGHTS s 1 AGGREGATE MAX),
    ~w(ZINTERSTORE d 2 k o WEIGHTS 1 s AGGREGATE MIN),
    ~w(ZUNIONSTORE d 2 k o),
    ~w(ZINTERSTORE d 2 k o),
    ~w(ZDIFFSTORE d 2 k o),
    ~w(HSET k f v),
    ~w(HMSET k f v),
    ~w(HSETNX k f v),
    ~w(HINCRBY k f n),
    ~w(HDEL k f),
    ~w(HGETDEL k FIELDS 1 f),
    ~w(HPEXPIREAT k 4102444800000 FIELDS 1 f),
    ~w(HPERSIST k FIELDS 1 f),
    ~w(HSETEX k FIELDS 1 f v),
    ~w(DEL k),
    ~w(UNLINK k),
    ~w(COPY k o DB db REPLACE),
    ~w(RENAME k o),
    ~w(RENAMENX k o),
    ~w(MOVE k db),
    ~w(PEXPIREAT k 4102444800000),
    ~w(PERSIST k),
    ~w(FLUSHDB),
    ~w(FLUSHALL),
    ~w(SWAPDB 0 1)
  ]

  for {server, port} <- [redis: 26378, valkey: 16378] do
    @tag :slow
    test "seeded writes match #{server}", context do
      seed = String.to_integer(System.get_env("FUZZ_SEED", "#{ExUnit.configuration()[:seed]}"))
      :rand.seed(:exsss, {seed, 2, 3})
      observe_divergence()
      {redis, id} = connect(unquote(port), context.test)

      try do
        for batch <- 1..16 do
          commands = Enum.map(Enum.shuffle(@templates), &instantiate/1)
          # Run a different slice on each database. Server errors leave the dataset unchanged.
          for {part, db} <- commands |> Enum.chunk_every(24) |> Enum.with_index() do
            Redix.pipeline!(redis, [["SELECT", rem(db, 3)] | part])
          end

          Redix.pipeline!(redis, [["MULTI"]] ++ Enum.take_random(commands, 5) ++ [["EXEC"]])

          Redix.command!(redis, [
            "EVAL",
            "redis.call('set','lua_a',1);redis.call('set','lua_b',2)",
            0
          ])

          compare_after_barrier(redis, id, batch, 0..2)
          refute_received {:divergence, _}
        end
      rescue
        error ->
          IO.puts(:stderr, "Replay #{unquote(server)} with FUZZ_SEED=#{seed}")
          reraise error, __STACKTRACE__
      end
    end
  end

  @tag :fuzz
  test "Valkey benchmark writes match the projection", context do
    observe_divergence()
    {redis, id} = connect(16383, context.test)

    {log, status} =
      System.cmd(
        "docker",
        [
          "exec",
          "veidrodelis-valkey-fuzz",
          "valkey-benchmark",
          "--fuzz",
          "-n",
          "500",
          "-c",
          "1",
          "--fuzz-loglevel",
          "debug"
        ],
        stderr_to_stdout: true
      )

    try do
      assert status == 0
      compare_after_barrier(redis, id, 1, 0..15, ["geo:", "bitmap:", "hll:", "stream:"])
    rescue
      error ->
        path =
          Path.join(System.tmp_dir!(), "veidrodelis-fuzz-#{System.system_time(:millisecond)}.log")

        File.write!(path, log)
        IO.puts(:stderr, "Fuzzer command log: #{path}")
        reraise error, __STACKTRACE__
    after
      IO.inspect(divergence_counts(%{}), label: "Valkey fuzzer divergences by command")
    end
  end

  defp observe_divergence do
    handler = make_ref()

    :ok =
      :telemetry.attach(
        handler,
        [:veidrodelis, :divergence],
        &__MODULE__.record_divergence/4,
        self()
      )

    on_exit(fn -> :telemetry.detach(handler) end)
  end

  def record_divergence(_, _, metadata, pid), do: send(pid, {:divergence, metadata.command})

  defp divergence_counts(counts) do
    receive do
      {:divergence, command} -> divergence_counts(Map.update(counts, command, 1, &(&1 + 1)))
    after
      0 -> counts
    end
  end

  defp instantiate(template) do
    key = fn -> "key:#{:rand.uniform(6)}" end
    source = key.()

    values = %{
      "k" => source,
      "o" => key.(),
      "d" => Enum.random([source, key.()]),
      "n" => Enum.random([-8, -1, 0, 1, 3, 10]),
      "m" => Enum.random([-10, -1, 0, 4]),
      "s" => Enum.random(["inf", "-inf", "1.5"]),
      "bound" => Enum.random(["(-inf", "(inf", "0"]),
      "v" => "#{:rand.uniform(4)}",
      "db" => :rand.uniform(3) - 1
    }

    Enum.map(template, &Map.get(values, &1, &1))
  end

  defp connect(port, id, policy \\ :resync) do
    {:ok, redis} = Redix.start_link(port: port)
    Redix.command!(redis, ["FLUSHALL"])

    {:ok, _} =
      Veidrodelis.start_link(id: id, backend: {:redis, [port: port, on_write_error: policy]})

    assert_within 5000 do
      assert :streaming == Veidrodelis.Redis.get_replication_state(id)
    end

    {redis, id}
  end

  defp compare_after_barrier(redis, id, batch, databases, ignored_prefixes \\ []) do
    version = "#{batch}"
    Redix.pipeline!(redis, [["SELECT", 0], ["SET", "fuzz:barrier", version]])

    assert_within 10_000 do
      assert {:ok, ^version} = Veidrodelis.get(id, 0, "fuzz:barrier")
    end

    for db <- databases do
      Redix.command!(redis, ["SELECT", db])
      keys = scan(redis, "0", []) |> Enum.uniq()
      ignored? = &String.starts_with?(&1, ignored_prefixes)
      projected = for key <- keys, not ignored?.(key), compare_value(redis, id, db, key), do: key

      local =
        Stream.unfold(:first, fn
          :first -> page(Veidrodelis.first(id, db, 256))
          key -> page(Veidrodelis.next(id, db, key, 256))
        end)
        |> Enum.concat()
        |> Enum.reject(ignored?)

      assert Enum.sort(projected) == Enum.sort(local)
    end
  end

  defp page({:ok, []}), do: nil
  defp page({:ok, keys}), do: {keys, List.last(keys)}

  defp scan(redis, cursor, acc) do
    [next, keys] = Redix.command!(redis, ["SCAN", cursor])
    if next == "0", do: keys ++ acc, else: scan(redis, next, keys ++ acc)
  end

  defp compare_value(redis, id, db, key) do
    pair =
      case Redix.command!(redis, ["TYPE", key]) do
        "string" ->
          {Redix.command!(redis, ["GET", key]), Veidrodelis.get(id, db, key)}

        "list" ->
          {Redix.command!(redis, ["LRANGE", key, 0, -1]), Veidrodelis.lrange(id, db, key, 0, -1)}

        "set" ->
          {:ok, members} = Veidrodelis.smembers(id, db, key)
          {Enum.sort(Redix.command!(redis, ["SMEMBERS", key])), {:ok, Enum.sort(members)}}

        "hash" ->
          fields =
            Redix.command!(redis, ["HGETALL", key])
            |> Enum.chunk_every(2)
            |> Map.new(fn [k, v] -> {k, v} end)

          {:ok, local} = Veidrodelis.hgetall(id, db, key)
          {fields, {:ok, Map.new(local)}}

        "zset" ->
          members =
            Redix.command!(redis, ["ZRANGE", key, 0, -1, "WITHSCORES"])
            |> Enum.chunk_every(2)
            |> Enum.map(fn [member, score] -> {member, score_value(score)} end)

          {members, Veidrodelis.zrange(id, db, key, 0, -1)}

        _unsupported ->
          nil
      end

    if pair do
      {expected, actual} = pair

      assert {:ok, expected} == actual,
             "mismatch for #{inspect(key)} in db #{db}: #{inspect(pair)}"

      true
    end
  end

  defp score_value("inf"), do: :pos_inf
  defp score_value("-inf"), do: :neg_inf
  defp score_value(value), do: elem(Float.parse(value), 0)
end
