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
