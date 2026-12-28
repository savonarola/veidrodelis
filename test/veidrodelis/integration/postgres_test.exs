defmodule Veidrodelis.PostgresTest do
  use ExUnit.Case, async: false
  use CommandMatchers
  alias Veidrodelis, as: V
  import ProjectionHelpers

  @pg [
    hostname: "127.0.0.1",
    port: 15432,
    username: "postgres",
    password: "vdr_test",
    database: "postgres"
  ]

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

  setup_all do
    {:ok, cleanup} = Postgrex.start_link(@pg)
    %{cleanup: cleanup}
  end

  setup %{cleanup: cleanup} = context do
    {:ok, conn} = Postgrex.start_link(@pg)
    name = unique()
    tables = Enum.map(Map.get(context, :table_suffixes, [""]), &(name <> &1))

    on_exit(fn ->
      Postgrex.query!(cleanup, "DROP PUBLICATION IF EXISTS #{name}", [])
      Postgrex.query!(cleanup, "DROP TABLE IF EXISTS #{Enum.join(tables, ", ")}", [])
    end)

    %{
      conn: conn,
      name: name,
      tables: tables,
      sql: fn query -> Postgrex.query!(conn, query, []) end
    }
  end

  defp persistent(%{name: name, sql: sql, cleanup: cleanup}, callback \\ Accounts) do
    on_exit(fn ->
      assert_within 5000 do
        assert [] ==
                 Postgrex.query!(
                   cleanup,
                   "SELECT 1 FROM pg_replication_slots WHERE slot_name=$1 AND active",
                   [name]
                 ).rows
      end

      Postgrex.query!(
        cleanup,
        "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=$1",
        [name]
      )
    end)

    sql.("CREATE TABLE #{name} (id integer primary key, name text, value text)")
    sql.("INSERT INTO #{name} VALUES (1,'Alice','before')")
    sql.("CREATE PUBLICATION #{name} FOR TABLE #{name}")

    opts =
      [
        publication: name,
        slot: name,
        slot_type: :persistent,
        callback_module: callback,
        callback_opts: [owner: self()]
      ] ++ @pg

    [id: :persistent, backend: {:postgres, opts}, reconnect_delay_ms: 500]
  end

  defp disconnect(%{sql: sql, name: name}) do
    assert [[true]] ==
             sql.(
               "SELECT pg_terminate_backend(active_pid, 5000) FROM pg_replication_slots WHERE slot_name='#{name}'"
             ).rows
  end

  test "persistent slots resume committed transactions without replaying the snapshot",
       %{sql: sql, name: name} = context do
    opts = persistent(context)
    {:ok, pid} = V.start_link(opts)
    assert_receive {:snapshot_end, 1}, 5000
    sql.("UPDATE #{name} SET name='Bob'")
    assert_receive {:ready, %{op: :update, new: %{"name" => "Bob"}}}, 5000
    assert {:ok, %{applied_lsn: before}} = V.Postgres.status(pid)
    {:ok, handle} = V.handle(:persistent)
    disconnect(context)
    assert {:ok, "Bob"} = V.get(handle, 0, "1")
    assert {:error, :read_only} = V.set(:persistent, 0, "1", "external")
    sql.("INSERT INTO #{name} VALUES (2,'Carol')")
    assert_receive {:ready, %{op: :insert, new: %{"name" => "Carol"}}}, 5000
    assert {:ok, %{applied_lsn: after_lsn, rows: 1}} = V.Postgres.status(pid)
    assert after_lsn > before
    assert {:ok, "Carol"} = V.get(handle, 0, "2")
    refute_received {:snapshot_end, _}
    refute_received {:ready, %{op: :update}}

    # A hard crash bypasses terminate/2 and leaves the slot for the restart.
    Process.unlink(pid)
    ref = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, :process, ^pid, :killed}, 3000

    assert_within 3000 do
      assert [[false, false]] ==
               sql.(
                 "SELECT active, temporary FROM pg_replication_slots WHERE slot_name='#{name}'"
               ).rows
    end

    {:ok, restarted} = V.start_link(opts)
    assert_receive {:snapshot_end, 2}, 5000

    assert_within 3000 do
      assert {:ok, "Carol"} = V.get(handle, 0, "2")
    end

    V.stop(restarted)
    assert [] == sql.("SELECT 1 FROM pg_replication_slots WHERE slot_name='#{name}'").rows
  end

  test "stopping a disconnected projection removes its persistent slot",
       %{sql: sql, name: name} = context do
    {:ok, pid} = V.start_link(Keyword.put(persistent(context), :reconnect, false))
    assert_receive {:snapshot_end, 1}, 5000

    assert_within 3000 do
      assert [[true]] ==
               sql.("SELECT active FROM pg_replication_slots WHERE slot_name='#{name}'").rows
    end

    disconnect(context)

    assert_within 3000 do
      assert {:ok, %{phase: :disconnected}} = V.Postgres.status(pid)
    end

    :ok = V.stop(pid)
    assert [] == sql.("SELECT 1 FROM pg_replication_slots WHERE slot_name='#{name}'").rows
  end

  test "shutdown leaves a replacement slot at a newer LSN untouched",
       %{sql: sql, name: name} = context do
    {:ok, pid} = V.start_link(Keyword.put(persistent(context), :reconnect, false))
    assert_receive {:snapshot_end, 1}, 5000

    assert_within 3000 do
      assert [[true]] ==
               sql.("SELECT active FROM pg_replication_slots WHERE slot_name='#{name}'").rows
    end

    disconnect(context)
    sql.("SELECT pg_drop_replication_slot('#{name}')")
    sql.("INSERT INTO #{name} VALUES (2,'offline')")
    sql.("SELECT * FROM pg_create_logical_replication_slot('#{name}', 'pgoutput')")
    :ok = V.stop(pid)

    assert [[false]] ==
             sql.("SELECT active FROM pg_replication_slots WHERE slot_name='#{name}'").rows
  end

  test "a second projection cannot replace a persistent slot during a snapshot", context do
    opts = persistent(context, PausedCopy)
    {:ok, owner} = V.start_link(opts)
    assert_receive {:copying, ^owner}, 5000
    {:ok, other} = V.start_link(Keyword.merge(opts, id: :other, reconnect: false))

    assert_within 3000 do
      assert {:ok, %{phase: :disconnected, error: :slot_busy}} = V.Postgres.status(other)
    end

    V.stop(other)
    send(owner, :continue)

    assert_within 3000 do
      assert V.ready?(owner)
    end

    V.stop(owner)
  end

  test "an interrupted persistent snapshot starts over with fresh callback state",
       %{sql: sql, name: name} = context do
    {:ok, pid} = V.start_link(persistent(context, PausedCopy))
    assert_receive {:copying, ^pid}, 5000
    {:links, links} = Process.info(pid, :links)
    [worker] = List.delete(links, self())
    Process.exit(worker, :kill)
    sql.("UPDATE #{name} SET value='replacement'")
    send(pid, :continue)
    assert_receive {:copying, ^pid}, 5000
    assert {:error, :not_ready} = V.get(:persistent, 0, name)
    send(pid, :continue)

    assert_within 3000 do
      assert {:ok, "replacement"} = V.get(:persistent, 0, name)
    end

    V.stop(pid)
  end

  test "persistent mode leaves an incompatible slot untouched",
       %{sql: sql, name: name} = context do
    opts = persistent(context)
    sql.("SELECT pg_create_physical_replication_slot('#{name}')")
    {:ok, pid} = V.start_link(Keyword.put(opts, :reconnect, false))

    assert_within 3000 do
      assert {:ok, %{phase: :disconnected, error: :incompatible_slot}} = V.Postgres.status(pid)
    end

    assert [["physical"]] ==
             sql.("SELECT slot_type FROM pg_replication_slots WHERE slot_name='#{name}'").rows

    V.stop(pid)
  end

  test "a persistent slot advanced beyond local progress forces a fresh snapshot",
       %{sql: sql, name: name} = context do
    {:ok, pid} = V.start_link(persistent(context))
    assert_receive {:snapshot_end, 1}, 5000

    assert_within 3000 do
      assert [[true]] ==
               sql.("SELECT active FROM pg_replication_slots WHERE slot_name='#{name}'").rows
    end

    disconnect(context)
    sql.("INSERT INTO #{name} VALUES (2,'offline')")
    sql.("SELECT pg_replication_slot_advance('#{name}', pg_current_wal_flush_lsn())")
    assert_receive {:snapshot_end, 2}, 5000

    assert_within 3000 do
      assert {:ok, "offline"} = V.get(:persistent, 0, "2")
    end

    V.stop(pid)
  end

  test "unknown slot types are rejected" do
    assert_raise ArgumentError, ~r/slot_type/, fn ->
      V.start_link(
        id: :bad,
        backend: {:postgres, [callback_module: Accounts, slot_type: :invalid]}
      )
    end
  end

  test "a missing persistent slot blocks reads until the replacement snapshot is ready",
       %{sql: sql, name: name} = context do
    {:ok, pid} = V.start_link(persistent(context, PausedCopy))
    assert_receive {:copying, ^pid}, 5000
    send(pid, :continue)

    assert_within 3000 do
      assert [[true]] ==
               sql.("SELECT active FROM pg_replication_slots WHERE slot_name='#{name}'").rows
    end

    {:ok, handle} = V.handle(:persistent)
    disconnect(context)
    sql.("SELECT pg_drop_replication_slot('#{name}')")
    sql.("UPDATE #{name} SET value='after'")
    assert_receive {:copying, ^pid}, 5000
    assert {:error, :diverged} = V.get(handle, 0, name)
    send(pid, :continue)

    assert_within 3000 do
      assert {:ok, "after"} = V.get(handle, 0, name)
    end

    V.stop(pid)
  end

  @tag table_suffixes: ["_a", "_b"]
  test "writes during snapshot and reconnect preserve both published tables", %{
    conn: conn,
    name: name,
    tables: [a, b],
    sql: sql
  } do
    for table <- [a, b] do
      sql.("CREATE TABLE #{table} (id integer primary key, value text, extra text)")
      sql.("INSERT INTO #{table} VALUES (1,'before',repeat(md5(random()::text), 10000))")
    end

    sql.("CREATE PUBLICATION #{name} FOR TABLE #{a}, #{b}")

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
  end

  @tag :fuzz
  test "PostgreSQL transactions match a fresh snapshot after randomized changes", %{
    conn: conn,
    name: name,
    sql: sql
  } do
    sql.("CREATE TABLE #{name} (id integer primary key, name text)")
    sql.("CREATE PUBLICATION #{name} FOR TABLE #{name}")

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
  end

  test "PostgreSQL defers publication until the complete first transaction commits", %{
    name: name,
    sql: sql
  } do
    sql.("CREATE TABLE #{name} (id integer primary key)")
    sql.("CREATE PUBLICATION #{name} FOR TABLE #{name}")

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
  end

  test "PostgreSQL imports a consistent snapshot then applies committed row changes", %{
    conn: conn,
    name: name,
    sql: sql
  } do
    sql.("CREATE TABLE #{name} (id integer primary key, name text)")
    sql.("CREATE PUBLICATION #{name} FOR TABLE #{name}")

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
  end
end
