defmodule Vdr.TS.RocksDB.RecoveryTest do
  use ExUnit.Case
  alias Veidrodelis, as: V
  @moduletag :tmp_dir
  @pg [
    hostname: "127.0.0.1",
    port: 15432,
    username: "postgres",
    password: "vdr_test",
    database: "postgres"
  ]
  @brokers [{"127.0.0.1", 19092}]

  defmodule Fold do
    def init(_), do: {:ok, 0}
    def dump(n), do: <<n::64>>

    def load(<<n::64>>) do
      send(Vdr.TS.RocksDB.RecoveryTest, {:restored, n})
      {:ok, n}
    end

    def handle_record(%{new: row}, _, n), do: put(row["name"], n)
    def handle_record(%{value: value}, _, n), do: put(value, n)
    def handle_tombstone(_, _, n), do: put("deleted", n)

    defp put(value, n),
      do:
        {:ok, [{0, {:rpush, "history", [value]}}, {0, {:set, "count", to_string(n + 1)}}], n + 1}
  end

  setup_all do
    Application.put_env(:kafka_ex, :disable_default_worker, true)
    {:ok, _} = Application.ensure_all_started(:kafka_ex)
    {:ok, _} = Application.ensure_all_started(:veidrodelis)
    :ok
  end

  setup %{tmp_dir: path} do
    Process.register(self(), __MODULE__)
    name = "r" <> Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)
    %{name: name, opts: [id: name, storage: {:rocksdb, path: path}]}
  end

  defp wait(fun, tries \\ 500)
  defp wait(fun, 0), do: assert(fun.())

  defp wait(fun, tries) do
    unless fun.() do
      Process.sleep(20)
      wait(fun, tries - 1)
    end
  end

  defp partial(redis) do
    [_, n] = Regex.run(~r/sync_partial_ok:(\d+)/, Redix.command!(redis, ["INFO", "stats"]))
    String.to_integer(n)
  end

  test "registration keeps the original store and publishes one reader for IDs and handles", %{
    name: id,
    opts: opts
  } do
    for engine <- [:memory, opts[:storage]] do
      store = Vdr.TS.create(storage: engine)

      registration = %Vdr.Handle{
        pid: self(),
        callback_module: Vdr.Projection.Storage,
        handle_state: %{ts_storage: store, ready: false}
      }

      :ok = Vdr.Registry.register(self(), id, registration)
      {:ok, {Vdr.ReadHandle, reader} = handle} = V.handle(id)
      assert ^reader = V.read_source(id)
      assert {:ok, script} = V.lua_load(id, "return ts.get('k')")
      assert {:error, :not_ready} = V.read_tx(id, 0, script)
      assert [{:ok, _}] = Vdr.TS.tx(store, [{0, {:set, "k", "published"}}])

      ready = put_in(registration.handle_state.ready, true)
      :ok = Vdr.Registry.register(self(), id, ready)
      assert {:ok, ^ready} = Vdr.Registry.lookup(id)
      assert ^reader = V.read_source(id)
      assert {:ok, ^handle} = V.handle(id)
      assert {:ok, "published"} = V.read_tx(id, 0, script)
      assert {:ok, "published"} = V.get(handle, 0, "k")
      :ok = Vdr.Registry.unregister(self(), id)
      assert {:error, :not_connected} = V.get(handle, 0, "k")
      :ok = Vdr.TS.destroy(store)
    end
  end

  test "one reader follows publication, rebuild and engine changes", %{name: id, opts: opts} do
    alias Vdr.Redis.Projection
    storage = Vdr.Projection.Storage.options(opts[:storage], :redis, id)
    {:ok, p} = Projection.init(id: id, lua_opts: [storage: storage])
    assert {:ok, {Vdr.ReadHandle, reader} = handle} = V.handle(id)
    assert is_reference(reader)
    assert {:error, :not_ready} = V.get(handle, 0, "k")

    p =
      Enum.reduce(["first", "second"], p, fn value, p ->
        {:ok, p} = Projection.handle_snapshot_start(p)
        {:ok, p} = Projection.handle_commands(p, [%{db: 0, command: {:set, "k", value}}])
        assert {:error, :not_ready} = V.read_tx(handle, 0, [{:get, "k"}])
        {:ok, p} = Projection.handle_snapshot_end(p)
        {:ok, p} = Projection.persist(p, "source", 100, 0)
        assert ^reader = V.read_source(handle)
        assert {:ok, ^value} = V.get(handle, 0, "k")
        assert {:ok, [ok: ^value]} = V.read_tx(handle, 0, [{:get, "k"}])
        assert {:ok, ["k"], :done} = V.next(handle, 0, limit: 2)
        assert {:ok, script} = V.lua_load(handle, "return ts.get('k')")
        assert {:ok, ^value} = V.read_tx(handle, 0, script)
        p
      end)

    :ok = Vdr.Registry.unregister(self(), id)
    :ok = Projection.handle_destroy(p)
    assert {:error, :not_connected} = V.get(handle, 0, "k")
    {:ok, p} = Projection.init(id: id)
    {:ok, p} = Projection.handle_snapshot_start(p)
    {:ok, p} = Projection.handle_commands(p, [%{db: 0, command: {:set, "k", "memory"}}])
    {:ok, p} = Projection.handle_snapshot_end(p)
    assert {:ok, "memory"} = V.get(handle, 0, "k")
    :ok = Projection.handle_destroy(p)
  end

  test "an open Redis MULTI survives a restart and stays private through EXEC", %{
    name: id,
    opts: opts
  } do
    alias Vdr.Redis.Projection
    storage = Vdr.Projection.Storage.options(opts[:storage], :redis, id)
    args = [id: id, lua_opts: [storage: storage]]
    {:ok, p} = Projection.init(args)
    {:ok, p} = Projection.handle_snapshot_start(p)
    {:ok, p} = Projection.handle_snapshot_end(p)

    {:ok, p} =
      Projection.handle_commands(p, [%{command: {:multi}}, %{db: 3, command: {:incr, "counter"}}])

    {:ok, p} = Projection.persist(p, "source", 100, 3)
    assert {:ok, nil} = V.get(id, 3, "counter")
    :ok = Projection.handle_destroy(p)
    {:ok, p} = Projection.init(args)
    {p, "source", 100, 3} = Projection.restore(p)
    assert {:ok, nil} = V.get(id, 3, "counter")

    {:ok, p} =
      Projection.handle_commands(p, [%{db: 3, command: {:incr, "counter"}}, %{command: {:exec}}])

    assert {:ok, nil} = V.get(id, 3, "counter")
    {:ok, p} = Projection.persist(p, "source", 150, 3)
    assert {:ok, "2"} = V.get(id, 3, "counter")
    old = V.read_source(id)
    {:ok, p} = Projection.handle_snapshot_start(p)
    {:ok, p} = Projection.handle_commands(p, [%{db: 3, command: {:set, "counter", "private"}}])
    {:ok, p} = Projection.persist(p, "replacement", 200, 3)
    assert {:error, :not_ready} = Vdr.TS.get(old, 3, "counter")
    assert {:error, :not_ready} = V.get(id, 3, "counter")
    :ok = Projection.handle_destroy(p)
  end

  test "Redis resumes PSYNC and the same handle sees committed watch updates", %{
    name: key,
    opts: opts
  } do
    client = [host: "127.0.0.1", port: 26378]
    {:ok, redis} = Redix.start_link(client)

    on_exit(fn ->
      {:ok, r} = Redix.start_link(client)
      Redix.command!(r, ["DEL", key])
      Redix.stop(r)
    end)

    opts = Keyword.put(opts, :backend, {:redis, client})
    Redix.command!(redis, ["SET", key, "1"])
    {:ok, pid} = V.start_link(opts)
    wait(fn -> V.get(key, 0, key) == {:ok, "1"} end)
    {:ok, handle} = V.handle(key)
    ref = make_ref()
    :ok = V.watch(key, 0, key, ref)
    Redix.command!(redis, ["INCR", key])
    assert_receive {^ref, %Vdr.WatchEvent.Update{}}, 3000
    assert {:ok, "2"} = V.get(handle, 0, key)
    :ok = V.stop(pid)
    before = partial(redis)
    Redix.command!(redis, ["INCR", key])
    {:ok, pid} = V.start_link(opts)
    wait(fn -> V.get(handle, 0, key) == {:ok, "3"} end)
    assert partial(redis) > before
    :ok = V.stop(pid)
  end

  test "Kafka resumes offsets and restores the callback counter", %{name: topic, opts: opts} do
    config = [brokers: @brokers, consumer_group: :no_consumer_group]
    {:ok, client} = KafkaEx.start_link_worker(:no_name, config)
    {:ok, _} = KafkaEx.API.create_topic(client, topic, num_partitions: 1, replication_factor: 1)

    on_exit(fn ->
      {:ok, c} = KafkaEx.start_link_worker(:no_name, config)
      KafkaEx.API.delete_topic(c, topic)
      GenServer.stop(c)
    end)

    wait(fn -> KafkaEx.API.latest_offset(client, topic, 0) == {:ok, 0} end)

    opts =
      Keyword.put(
        opts,
        :backend,
        {:kafka, [brokers: @brokers, topic: topic, callback_module: Fold]}
      )

    {:ok, _} = KafkaEx.API.produce_one(client, topic, 0, "a", key: "x")
    {:ok, pid} = V.start_link(opts)
    wait(fn -> V.get(topic, 0, "count") == {:ok, "1"} end)
    :ok = V.stop(pid)
    {:ok, _} = KafkaEx.API.produce_one(client, topic, 0, "b", key: "x")
    {:ok, pid} = V.start_link(opts)
    assert_receive {:restored, 1}
    wait(fn -> V.get(topic, 0, "count") == {:ok, "2"} end)
    assert {:ok, ["a", "b"]} = V.lrange(topic, 0, "history", 0, -1)
    :ok = V.stop(pid)
  end

  test "Postgres retains the slot and consumes offline changes without a new snapshot", %{
    name: name,
    opts: opts
  } do
    {:ok, c} = Postgrex.start_link(@pg)
    sql = fn q -> Postgrex.query!(c, q, []) end

    on_exit(fn ->
      {:ok, c} = Postgrex.start_link(@pg)

      wait(fn ->
        Postgrex.query!(
          c,
          "SELECT 1 FROM pg_replication_slots WHERE slot_name='#{name}' AND active",
          []
        ).rows == []
      end)

      Postgrex.query!(
        c,
        "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name='#{name}'",
        []
      )

      Postgrex.query!(c, "DROP PUBLICATION IF EXISTS #{name}", [])
      Postgrex.query!(c, "DROP TABLE IF EXISTS #{name}", [])
    end)

    sql.("CREATE TABLE #{name} (id integer primary key,name text)")
    sql.("INSERT INTO #{name} VALUES (1,'a')")
    sql.("CREATE PUBLICATION #{name} FOR TABLE #{name}")

    opts =
      Keyword.put(
        opts,
        :backend,
        {:postgres,
         [publication: name, slot: name, slot_type: :persistent, callback_module: Fold] ++ @pg}
      )

    {:ok, pid} = V.start_link(opts)
    wait(fn -> V.get(name, 0, "count") == {:ok, "1"} end)
    :ok = V.stop(pid)

    wait(fn ->
      sql.("SELECT active FROM pg_replication_slots WHERE slot_name='#{name}'").rows == [[false]]
    end)

    sql.("UPDATE #{name} SET name='b'")
    {:ok, pid} = V.start_link(opts)
    assert_receive {:restored, 1}
    wait(fn -> V.get(name, 0, "count") == {:ok, "2"} end)
    assert {:ok, ["a", "b"]} = V.lrange(name, 0, "history", 0, -1)
    :ok = V.stop(pid)
  end
end
