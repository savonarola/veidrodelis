defmodule Veidrodelis.ProjectionsTest do
  use ExUnit.Case, async: false
  use CommandMatchers
  alias Veidrodelis, as: V

  defmodule Devices do
    @behaviour Vdr.MQTT.Projection
    def init(opts), do: {:ok, {opts[:owner], 0}}

    def handle_record(%{topic: topic, payload: payload}, status, {owner, count}) do
      send(owner, {status, payload, count})

      case payload do
        "publish" -> {:ready, [{0, {:set, "count", to_string(count)}}], {owner, count + 1}}
        "fail" -> {:error, :bad_message}
        "bad-write" -> {:ok, [{0, {:set, topic, "x"}}, {0, {:incr, topic}}], {owner, count}}
        "" -> {:ok, [{0, {:del, [topic]}}], {owner, count + 1}}
        _ -> {:ok, [{0, {:set, topic, payload}}], {owner, count + 1}}
      end
    end
  end

  defmodule Raw do
    @behaviour Vdr.MQTT.Projection
    def init(_), do: {:ready, nil}

    def handle_record(%{topic: key, payload: value}, :ready, nil),
      do: {:ok, [{0, {:set, key, value}}], nil}
  end

  defmodule Users do
    @behaviour Vdr.Kafka.Projection
    def init(_), do: {:ok, 0}

    def handle_record(r, _, n),
      do: {:ok, [{0, {:set, r.key, r.value}}, {0, {:set, "seen", to_string(n + 1)}}], n + 1}

    def handle_tombstone(r, _, n), do: {:ok, [{0, {:del, [r.key]}}], n + 1}
  end

  defmodule Delayed do
    @behaviour Vdr.Kafka.Projection
    def init(opts), do: {:ok, opts[:owner]}

    def handle_replay_end(:initializing, owner) do
      send(owner, :caught_up)
      {:ok, [{1, {:set, "boundary", "yes"}}], :waiting}
    end

    def handle_record(r, :initializing, :waiting),
      do: {:ready, [{1, {:set, r.key, r.value}}], :done}

    def handle_tombstone(_, _, state), do: {:ok, [], state}
  end

  defmodule Boundary do
    @behaviour Vdr.Kafka.Projection
    def init(opts), do: {:ready, opts[:owner]}

    def handle_record(record, :ready, owner) do
      send(owner, {:record, record})

      if record.value == "pause" do
        receive do
          :continue -> :ok
        after
          5000 -> raise "replay timed out"
        end
      end

      {:ok, [], owner}
    end

    def handle_tombstone(_, _, owner), do: {:ok, [], owner}

    def handle_replay_end(:ready, owner) do
      send(owner, :boundary)
      {:ok, [], owner}
    end
  end

  defmodule Accounts do
    @behaviour Vdr.Postgres.Projection
    def init(opts), do: {:ok, {opts[:owner], 0}}

    def handle_record(r, status, {owner, n}) do
      send(owner, {status, r})

      ops =
        case r.op do
          :truncate ->
            [{0, {:flushdb}}]

          :delete ->
            [{0, {:del, [r.old["id"]]}}]

          _ ->
            remove =
              if r.old && r.old["id"] != r.new["id"], do: [{0, {:del, [r.old["id"]]}}], else: []

            remove ++ [{0, {:set, r.new["id"], r.new["name"] || "(null)"}}]
        end

      {:ok, ops, {owner, n + 1}}
    end

    def handle_snapshot_end(:initializing, {owner, n}) do
      send(owner, {:snapshot_end, n})
      {:ready, [{1, {:set, "rows", to_string(n)}}], {owner, n}}
    end
  end

  defmodule PausedCopy do
    @behaviour Vdr.Postgres.Projection
    def init(opts), do: {:ok, {opts[:owner], true}}

    def handle_record(row, status, {owner, pause}) do
      if pause do
        send(owner, {:copying, self()})

        receive do
          :continue -> :ok
        after
          5000 -> raise "snapshot timed out"
        end
      end

      send(owner, {status, row})
      {:ok, [{0, {:set, row.table, row.new["value"]}}], {owner, false}}
    end
  end

  defmodule Deferred do
    @behaviour Vdr.Postgres.Projection
    def init(opts), do: {:ok, opts[:owner]}

    def handle_snapshot_end(:initializing, owner) do
      send(owner, :empty_snapshot)
      {:ok, [], {owner, 0}}
    end

    def handle_record(row, :initializing, {owner, n}) do
      if n == 1 do
        send(owner, {:second_row, self()})

        receive do
          :continue -> :ok
        after
          5000 -> raise "commit timed out"
        end
      end

      action = if n == 0, do: :ready, else: :ok
      {action, [{0, {:set, row.new["id"], "present"}}], {owner, n + 1}}
    end
  end

  @mqtt [host: "127.0.0.1", port: 11883]
  @pg [
    hostname: "127.0.0.1",
    port: 15432,
    username: "postgres",
    password: "vdr_test",
    database: "postgres"
  ]
  @brokers [{"127.0.0.1", 19092}]

  defp unique, do: "vdr_" <> Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)

  defp start(id, name, mod, opts) do
    opts = [callback_module: mod, callback_opts: [owner: self()]] ++ opts
    {:ok, pid} = V.start_link(id: id, backend: {name, opts}, reconnect_delay_ms: 100)
    assert V.backend(pid) == name
    assert V.backend(id) == name
    pid
  end

  test "reject missing backend, flat options and missing Kafka tombstone callback" do
    assert_raise KeyError, fn -> V.start_link(id: :missing) end

    assert_raise ArgumentError, fn ->
      V.start_link(id: :bad, host: "foo", backend: {:redis, []})
    end

    assert_raise ArgumentError, ~r/handle_tombstone/, fn ->
      V.start_link(id: :bad, backend: {:kafka, [callback_module: Raw]})
    end

    assert {:error, :not_found} = V.status(:missing)
    assert {:error, :not_found} = V.Kafka.get_offsets(:missing)
    assert {:error, :not_found} = V.Kafka.get_lag(:missing)
    assert {:error, :not_found} = V.Postgres.status(:missing)
    assert {:error, :not_found} = V.MQTT.get_connection_state(:missing)
    refute V.ready?(:missing)
  end

  defp subscribe(id, mod, filter) do
    pid = start(id, :mqtt, mod, [topic_filter: filter] ++ @mqtt)

    assert_within 5000 do
      assert {:ok, %{phase: :streaming, qos: 1}} = V.MQTT.get_connection_state(pid)
    end

    pid
  end

  defp publisher do
    {:ok, client} = :emqtt.start_link(host: ~c"127.0.0.1", port: 11883, proto_ver: :v5)
    {:ok, _} = :emqtt.connect(client)
    client
  end

  test "MQTT state, watch barrier, explicit readiness and application deletion policy" do
    prefix = unique()
    topic = prefix <> "/a"
    pid = subscribe(:devices, Devices, prefix <> "/+")
    raw = subscribe(:raw, Raw, topic)
    assert :initializing == V.status(pid)
    assert V.ready?(raw)
    assert {:error, :wrong_backend} = V.Redis.get_connected_to(pid)
    {:ok, handle} = V.handle(:devices)
    :ok = V.watch(:devices, 0, topic, :watch)
    client = publisher()
    {:ok, _} = :emqtt.publish(client, topic, "on", 1)
    assert_receive {:initializing, "on", 0}, 2000
    assert {:error, :not_ready} = V.get(handle, 0, topic)
    {:ok, _} = :emqtt.publish(client, topic, "publish", 1)
    assert_receive {:watch, %Vdr.WatchEvent.Init{}}, 2000
    assert V.ready?(pid)
    assert {:ok, "on"} = V.get(handle, 0, topic)
    assert {:ok, "1"} = V.read_tx(:devices, 0, "return ts.get('count')")
    {:ok, _} = :emqtt.publish(client, topic, "", 1)
    assert_receive {:ready, "", 2}, 2000
    assert_receive {:watch, %Vdr.WatchEvent.Update{}}, 2000
    assert {:ok, nil} = V.get(handle, 0, topic)

    assert_within 2000 do
      assert {:ok, ""} = V.get(:raw, 0, topic)
    end

    :ok = V.stop(pid)
    replacement = subscribe(:devices, Raw, topic)
    assert {:error, :not_found} = V.backend(pid)
    assert V.ready?(replacement)
    assert {:ok, nil} = V.get(handle, 0, topic)
  end

  test "MQTT resubscribes and keeps callback state across a lost connection" do
    topic = unique()
    pid = subscribe(:recover, Devices, topic)
    client = publisher()
    {:ok, _} = :emqtt.publish(client, topic, "publish", 1)
    assert_receive {:initializing, "publish", 0}, 2000
    old = :sys.get_state(pid).worker
    Process.exit(old, :shutdown)

    assert_within 3000 do
      assert :sys.get_state(pid).worker != old
      assert {:ok, %{phase: :streaming}} = V.MQTT.get_connection_state(pid)
    end

    {:ok, _} = :emqtt.publish(client, topic, "again", 1)
    assert_receive {:ready, "again", 1}, 2000
  end

  test "a persistent MQTT session delivers QoS 1 messages queued during disconnect" do
    topic = unique()

    opts =
      [
        topic_filter: topic,
        callback_module: Devices,
        callback_opts: [owner: self()],
        clientid: unique(),
        clean_start: false,
        properties: %{:"Session-Expiry-Interval" => 10},
        user_properties: [{"source", "test"}]
      ] ++ @mqtt

    {:ok, pid} = V.start_link(id: :persistent, backend: {:mqtt, opts}, reconnect_delay_ms: 1000)

    assert_within 3000 do
      assert {:ok, %{phase: :streaming}} = V.MQTT.get_connection_state(pid)
    end

    client = publisher()
    Process.exit(:sys.get_state(pid).worker, :shutdown)

    assert_within 800 do
      assert {:ok, %{phase: :disconnected}} = V.MQTT.get_connection_state(pid)
    end

    {:ok, _} = :emqtt.publish(client, topic, "queued", 1)
    assert_receive {:initializing, "queued", 0}, 4000
    {:ok, _} = :emqtt.publish(client, topic, "publish", 1)

    assert_within 3000 do
      assert {:ok, "queued"} = V.get(:persistent, 0, topic)
    end
  end

  @tag :fuzz
  test "MQTT preserves arbitrary payloads, empty binaries and repeated deliveries" do
    prefix = unique()
    subscribe(:binary, Raw, prefix <> "/#")
    client = publisher()

    expected =
      Enum.reduce(1..150, %{}, fn _, acc ->
        topic = prefix <> "/" <> to_string(:rand.uniform(12))

        value =
          Enum.random([
            "",
            :crypto.strong_rand_bytes(:rand.uniform(256)),
            Map.get(acc, topic, "")
          ])

        {:ok, _} = :emqtt.publish(client, topic, value, 1)
        Map.put(acc, topic, value)
      end)

    assert_within 3000 do
      for {topic, value} <- expected, do: assert(V.get(:binary, 0, topic) == {:ok, value})
    end
  end

  for failure <- ["bad-write", "fail"] do
    test "MQTT invalidates the view after #{failure}" do
      topic = unique()
      pid = subscribe(:failure, Devices, topic)
      :ok = V.watch(:failure, 0, topic, :failed_write)
      client = publisher()
      for msg <- ["publish", unquote(failure)], do: :emqtt.publish(client, topic, msg, 1)

      assert_within 3000 do
        assert V.status(pid) == :diverged
        assert {:error, :diverged} = V.get(:failure, 0, topic)
      end

      refute_received {:failed_write, %Vdr.WatchEvent.Update{}}
    end
  end

  defp kafka do
    topic = unique()

    {:ok, client} =
      KafkaEx.start_link_worker(:no_name, brokers: @brokers, consumer_group: :no_consumer_group)

    {:ok, _} = KafkaEx.API.create_topic(client, topic, num_partitions: 2, replication_factor: 1)

    assert_within 5000 do
      assert {:ok, [%{partitions: [_, _] = partitions}]} =
               KafkaEx.API.topics_metadata(client, [topic])

      for partition <- partitions do
        assert partition.leader >= 0
        assert {:ok, 0} = KafkaEx.API.latest_offset(client, topic, partition.partition_id)
      end
    end

    on_exit(fn ->
      {:ok, cleanup} =
        KafkaEx.start_link_worker(:no_name, brokers: @brokers, consumer_group: :no_consumer_group)

      KafkaEx.API.delete_topic(cleanup, topic)
      GenServer.stop(cleanup)
    end)

    {client, topic}
  end

  test "Redis reports local availability separately from protocol state" do
    {:ok, pid} = V.start_link(id: :redis_status, backend: {:redis, [port: 16378]})
    assert :redis == V.backend(:redis_status)
    assert :redis == V.backend(pid)

    assert_within 5000 do
      assert :ready == V.status(pid)
      assert V.ready?(:redis_status)
      assert :streaming == V.Redis.get_replication_state(pid)
    end

    assert {:error, :wrong_backend} = V.Kafka.status(pid)
  end

  test "Kafka replays all partitions independently and distinguishes empty values from tombstones" do
    {client, topic} = kafka()

    for {partition, k, v} <- [{0, "x", "old"}, {0, "x", "new"}, {1, "y", ""}] do
      assert {:ok, _} = KafkaEx.API.produce_one(client, topic, partition, v, key: k)
    end

    for id <- [:one, :two] do
      pid = start(id, :kafka, Users, brokers: @brokers, topic: topic)

      assert_within 5000 do
        assert {:ok, %{phase: :streaming}} = V.Kafka.status(pid)
        assert V.ready?(pid)
        assert {:ok, "new"} = V.get(id, 0, "x")
        assert {:ok, ""} = V.get(id, 0, "y")
      end
    end

    assert {:ok, _} = KafkaEx.API.produce_one(client, topic, 0, nil, key: "x")

    assert_within 5000 do
      for id <- [:one, :two] do
        assert {:ok, nil} = V.get(id, 0, "x")
        assert {:ok, %{0 => 3, 1 => 1}} = V.Kafka.get_offsets(id)
        assert {:ok, %{0 => 0, 1 => 0}} = V.Kafka.get_lag(id)
      end
    end
  end

  test "Kafka replay end can defer publication even on an empty topic" do
    {client, topic} = kafka()
    pid = start(:delayed, :kafka, Delayed, brokers: @brokers, topic: topic)
    assert_receive :caught_up, 5000
    refute V.ready?(pid)
    {:ok, _} = KafkaEx.API.produce_one(client, topic, 1, "Alice", key: "name")

    assert_within 5000 do
      assert {:ok, "Alice"} = V.get(:delayed, 1, "name")
      assert {:ok, "yes"} = V.get(:delayed, 1, "boundary")
    end

    refute_received :caught_up
  end

  test "Kafka preserves duplicate headers and calls replay end before concurrent live writes" do
    {client, topic} = kafka()
    headers = for v <- ~w(a b), do: KafkaEx.Messages.Header.new("tag", v)
    {:ok, _} = KafkaEx.API.produce_one(client, topic, 0, "pause", key: "k", headers: headers)
    pid = start(:boundary, :kafka, Boundary, brokers: @brokers, topic: topic)
    assert_receive {:record, %{headers: [{"tag", "a"}, {"tag", "b"}]}}, 5000
    {:ok, _} = KafkaEx.API.produce_one(client, topic, 1, "live", key: "l")
    send(pid, :continue)
    assert_receive event, 5000
    assert event == :boundary
    assert_receive {:record, %{value: "live", offset: 0}}, 5000
    refute_received :boundary
  end

  @tag :fuzz
  test "random Kafka overwrites, deletes and reconnects agree with a map" do
    {client, topic} = kafka()
    pid = start(:churn, :kafka, Users, brokers: @brokers, topic: topic, max_bytes: 4096)

    assert_within 5000 do
      assert V.ready?(pid)
    end

    Enum.reduce(1..8, {%{}, %{0 => 0, 1 => 0}}, fn round, {expected, offsets} ->
      {expected, offsets} =
        Enum.reduce(0..1, {expected, offsets}, fn p, {map, pos} ->
          records =
            for _ <- 1..50 do
              key = "#{p}:#{:rand.uniform(8)}"
              value = Enum.random([nil, "", Integer.to_string(:rand.uniform(1000))])
              %{key: key, value: value}
            end

          {:ok, _} = KafkaEx.API.produce(client, topic, p, records)
          map = Enum.reduce(records, map, &Map.put(&2, &1.key, &1.value))
          {map, Map.update!(pos, p, &(&1 + length(records)))}
        end)

      if round == 4, do: Process.exit(:sys.get_state(pid).worker, :shutdown)

      assert_within 5000 do
        assert V.Kafka.get_offsets(pid) == {:ok, offsets}
        for {key, value} <- expected, do: assert(V.get(:churn, 0, key) == {:ok, value})
      end

      {expected, offsets}
    end)
  end

  test "writes during snapshot and reconnect preserve both published tables" do
    {:ok, conn} = Postgrex.start_link(@pg)
    name = unique()
    a = name <> "_a"
    b = name <> "_b"
    sql = fn query -> Postgrex.query!(conn, query, []) end

    for table <- [a, b] do
      sql.("CREATE TABLE #{table} (id integer primary key, value text, extra text)")
      sql.("INSERT INTO #{table} VALUES (1,'before',repeat(md5(random()::text), 10000))")
    end

    sql.("CREATE PUBLICATION #{name} FOR TABLE #{a}, #{b}")

    try do
      pid = start(:copy, :postgres, PausedCopy, [publication: name, slot: name] ++ @pg)
      assert_receive {:copying, ^pid}, 5000
      assert V.status(:copy) == :initializing
      {:ok, handle} = V.handle(:copy)

      Postgrex.transaction(conn, fn c ->
        for t <- [a, b], do: Postgrex.query!(c, "UPDATE #{t} SET value='after'", [])
      end)

      send(pid, :continue)

      for _ <- 1..2,
          do: assert_receive({:initializing, %{op: :snapshot, new: %{"value" => "before"}}}, 3000)

      for _ <- 1..2,
          do: assert_receive({:ready, %{op: :update, new: %{"extra" => :unchanged}}}, 3000)

      assert_within 3000 do
        assert {:ok, [ok: "after", ok: "after"]} = V.read_tx(handle, 0, [{:get, a}, {:get, b}])
      end

      sql.(
        "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name='#{name}'"
      )

      assert_receive {:copying, ^pid}, 5000
      assert {:ok, "after"} = V.get(handle, 0, a)
      send(pid, :continue)

      assert_within 3000 do
        assert {:ok, %{phase: :streaming, rows: 2}} = V.Postgres.status(pid)
      end

      :ok = V.stop(pid)
    after
      sql.("DROP PUBLICATION #{name}")
      sql.("DROP TABLE #{a}, #{b}")
    end
  end

  @tag :fuzz
  test "PostgreSQL transactions match a fresh snapshot after randomized changes" do
    {:ok, conn} = Postgrex.start_link(@pg)
    name = unique()
    sql = fn query -> Postgrex.query!(conn, query, []) end
    sql.("CREATE TABLE #{name} (id integer primary key, name text)")
    sql.("CREATE PUBLICATION #{name} FOR TABLE #{name}")

    try do
      live = start(:live, :postgres, Accounts, [publication: name, slot: name] ++ @pg)
      assert_receive {:snapshot_end, 0}, 5000

      for round <- 1..20 do
        Postgrex.transaction(conn, fn c ->
          for _ <- 1..10 do
            id = :rand.uniform(16)

            if :rand.uniform(4) == 1 do
              Postgrex.query!(c, "DELETE FROM #{name} WHERE id=$1", [id])
            else
              value = Enum.random([nil, "", "λ", to_string(:rand.uniform(10000))])

              Postgrex.query!(
                c,
                "INSERT INTO #{name} VALUES ($1,$2) ON CONFLICT(id) DO UPDATE SET name=excluded.name",
                [id, value]
              )
            end
          end

          if rem(round, 5) == 0, do: Postgrex.rollback(c, :discard)
        end)
      end

      sql.("INSERT INTO #{name} VALUES (0,'barrier')")

      assert_within 5000 do
        assert {:ok, "barrier"} = V.get(:live, 0, "0")
      end

      copy = start(:fresh, :postgres, Accounts, [publication: name, slot: unique()] ++ @pg)

      assert_within 5000 do
        assert V.ready?(copy)
      end

      for id <- 0..16 do
        key = to_string(id)
        assert V.get(:live, 0, key) == V.get(:fresh, 0, key)
      end

      V.stop(live)
      V.stop(copy)
    after
      sql.("DROP PUBLICATION #{name}")
      sql.("DROP TABLE #{name}")
    end
  end

  test "PostgreSQL defers publication until the complete first transaction commits" do
    {:ok, conn} = Postgrex.start_link(@pg)
    name = unique()
    sql = fn query -> Postgrex.query!(conn, query, []) end
    sql.("CREATE TABLE #{name} (id integer primary key)")
    sql.("CREATE PUBLICATION #{name} FOR TABLE #{name}")

    try do
      pid = start(:deferred, :postgres, Deferred, [publication: name, slot: name] ++ @pg)
      assert_receive :empty_snapshot, 5000
      refute V.ready?(pid)
      :ok = V.watch(:deferred, 0, "1", :published)
      sql.("INSERT INTO #{name} VALUES (1), (2)")
      assert_receive {:second_row, ^pid}, 3000
      refute V.ready?(pid)
      assert {:error, :not_ready} = V.get(:deferred, 0, "1")
      refute_received {:published, _}
      send(pid, :continue)
      assert_receive {:published, %Vdr.WatchEvent.Init{}}, 3000

      assert {:ok, [ok: "present", ok: "present"]} =
               V.read_tx(:deferred, 0, [{:get, "1"}, {:get, "2"}])

      :ok = V.stop(pid)
    after
      sql.("DROP PUBLICATION #{name}")
      sql.("DROP TABLE #{name}")
    end
  end

  test "PostgreSQL imports a consistent snapshot then applies committed row changes" do
    {:ok, conn} = Postgrex.start_link(@pg)
    name = unique()
    sql = fn query -> Postgrex.query!(conn, query, []) end
    sql.("CREATE TABLE #{name} (id integer primary key, name text)")
    sql.("CREATE PUBLICATION #{name} FOR TABLE #{name}")

    try do
      sql.("INSERT INTO #{name} VALUES (1,'Alice'),(2,NULL)")

      pid =
        start(
          :accounts,
          :postgres,
          Accounts,
          [publication: name, slot: name, snapshot_batch: 1] ++ @pg
        )

      assert_receive {:snapshot_end, 2}, 5000

      assert_within 2000 do
        assert V.ready?(pid)
      end

      assert {:ok, "Alice"} = V.get(:accounts, 0, "1")
      assert {:ok, "(null)"} = V.get(:accounts, 0, "2")
      assert {:ok, "2"} = V.get(:accounts, 1, "rows")

      Postgrex.transaction(conn, fn c ->
        Postgrex.query!(c, "INSERT INTO #{name} VALUES (3,'ignored')", [])
        Postgrex.rollback(c, :rollback)
      end)

      Postgrex.transaction(conn, fn c ->
        Postgrex.query!(c, "UPDATE #{name} SET id = 4 WHERE id = 1", [])
        Postgrex.query!(c, "DELETE FROM #{name} WHERE id = 2", [])
        Postgrex.query!(c, "INSERT INTO #{name} VALUES (5,'Bob')", [])
      end)

      assert_receive {:ready, %{op: :update, old: %{"id" => "1"}, xid: xid}}, 3000
      assert_receive {:ready, %{op: :delete, xid: ^xid}}, 3000
      assert_receive {:ready, %{op: :insert, xid: ^xid, new: %{"id" => "5"}}}, 3000

      assert_within 3000 do
        assert {:ok, "Bob"} = V.get(:accounts, 0, "5")
        assert {:ok, "Alice"} = V.get(:accounts, 0, "4")
        for id <- ~w(1 2 3), do: assert({:ok, nil} = V.get(:accounts, 0, id))
      end

      sql.("TRUNCATE #{name}")

      assert_within 3000 do
        assert {:ok, nil} = V.get(:accounts, 0, "4")
        assert {:ok, %{phase: :streaming, applied_lsn: n}} = V.Postgres.status(pid)
        assert is_integer(n) and n > 0
      end

      :ok = V.stop(pid)

      assert_within 3000 do
        assert [] == sql.("SELECT 1 FROM pg_replication_slots WHERE slot_name='#{name}'").rows
      end
    after
      sql.("DROP PUBLICATION #{name}")
      sql.("DROP TABLE #{name}")
    end
  end
end
