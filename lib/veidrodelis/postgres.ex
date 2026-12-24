defmodule Veidrodelis.Postgres do
  @moduledoc """
  Project a PostgreSQL 15+ publication. Supply `:publication`, `:slot`, a
  `Vdr.Postgres.Projection` module and Postgrex connection options.

  Each connection owns a temporary logical slot. Reconnection starts a new
  consistent snapshot. PostgreSQL releases the old slot when the session ends.
  """
  alias Postgrex.ReplicationConnection, as: Connection
  alias Vdr.Projection.Server
  alias Vdr.Postgres.{PgOutput, Record}
  @compile {:no_warn_undefined, [Postgrex, Connection]}

  @doc "Return the slot, phase, snapshot row count, applied LSN and observed WAL lag in bytes."
  @spec status(term()) :: map() | {:error, :wrong_backend}
  def status(id), do: Vdr.Projection.diagnostic(id, :postgres, :diagnostics)

  @connection [
    :hostname,
    :port,
    :database,
    :username,
    :password,
    :ssl,
    :socket_dir,
    :connect_timeout
  ]
  @doc false
  def validate!(opts) do
    unless Code.ensure_loaded?(Connection),
      do: raise(ArgumentError, "add :postgrex to use PostgreSQL")

    opts =
      Keyword.validate!(
        opts,
        @connection ++
          [
            :slot,
            :publication,
            snapshot_batch: 500,
            snapshot_timeout: 300_000,
            transaction_limit: 100_000,
            transaction_bytes: 64 * 1024 * 1024
          ]
      )

    for key <- [:slot, :publication] do
      unless is_binary(opts[key]) and Regex.match?(~r/\A[a-z_][a-z0-9_]{0,62}\z/, opts[key]),
        do: raise(ArgumentError, "expected a lowercase PostgreSQL identifier for #{key}")
    end

    for key <- [:snapshot_batch, :snapshot_timeout, :transaction_limit, :transaction_bytes] do
      unless is_integer(opts[key]) and opts[key] > 0, do: raise(ArgumentError, "invalid #{key}")
    end

    opts
  end

  @doc false
  def connect(owner, opts) do
    config =
      Keyword.take(opts, @connection) ++
        [parameters: [DateStyle: "ISO", TimeZone: "UTC", bytea_output: "hex"]]

    Connection.start_link(__MODULE__, {owner, opts, config}, [sync_connect: false] ++ config)
  end

  @doc false
  def init({owner, opts, config}) do
    {:ok,
     %{
       owner: owner,
       opts: opts,
       config: config,
       tx: nil,
       relations: %{},
       tables: %{},
       info: %{slot: opts[:slot], phase: :snapshot, rows: 0, applied_lsn: nil, lag_bytes: nil}
     }}
  end

  @doc false
  def handle_connect(s) do
    {:query,
     "CREATE_REPLICATION_SLOT #{s.opts[:slot]} TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')", s}
  end

  @doc false
  def handle_result([%{rows: [[_, point, snapshot, "pgoutput"]]}], s) do
    {:ok, lsn} = Connection.decode_lsn(point)
    true = Regex.match?(~r/\A[0-9A-Fa-f-]+\z/, snapshot)
    Server.deliver(s.owner, [], s.info)
    {tables, info} = copy_snapshot(s, snapshot)
    info = %{info | phase: :streaming, applied_lsn: lsn}
    Server.deliver(s.owner, [:handle_snapshot_end], info)

    sql =
      "START_REPLICATION SLOT #{s.opts[:slot]} LOGICAL #{point} (proto_version '1', publication_names '#{s.opts[:publication]}')"

    {:stream, sql, [], %{s | tables: tables, info: info}}
  end

  def handle_result(_, _), do: {:disconnect, :slot_creation_failed}

  defp copy_snapshot(s, snapshot) do
    {:ok, pid} = Postgrex.start_link(s.config)

    try do
      {:ok, result} =
        Postgrex.transaction(
          pid,
          fn conn ->
            Postgrex.query!(
              conn,
              "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
              []
            )

            Postgrex.query!(conn, "SET TRANSACTION SNAPSHOT '#{snapshot}'", [])
            Postgrex.query!(conn, "SET LOCAL row_security = off", [])
            tables = publication(conn, s.opts[:publication])

            info =
              Enum.reduce(tables, s.info, fn {{schema, table}, cols}, info ->
                fields =
                  Enum.map_join(cols, ", ", fn col ->
                    name = identifier(col)

                    "CASE WHEN #{name} IS NULL THEN NULL ELSE pg_catalog.format('%s', #{name}) END"
                  end)

                query = "SELECT #{fields} FROM ONLY #{identifier(schema)}.#{identifier(table)}"

                Postgrex.stream(conn, query, [], max_rows: s.opts[:snapshot_batch])
                |> Enum.reduce(info, fn result, info ->
                  events =
                    for row <- result.rows do
                      %Record{
                        op: :snapshot,
                        schema: schema,
                        table: table,
                        new: Map.new(Enum.zip(cols, row))
                      }
                    end

                  info = %{info | rows: info.rows + length(events)}
                  Server.deliver(s.owner, events, info)
                  info
                end)
              end)

            {tables, info}
          end,
          timeout: s.opts[:snapshot_timeout]
        )

      result
    after
      GenServer.stop(pid)
    end
  end

  defp publication(conn, name) do
    %{rows: [[true]]} =
      Postgrex.query!(
        conn,
        """
        SELECT pubinsert AND pubupdate AND pubdelete AND pubtruncate AND NOT pubviaroot
        FROM pg_catalog.pg_publication WHERE pubname = $1
        """,
        [name]
      )

    result =
      Postgrex.query!(
        conn,
        """
        SELECT p.schemaname, p.tablename, p.attnames::text[],
               p.rowfilter IS NULL AND NOT c.relispartition AND c.relkind = 'r'
               AND cardinality(p.attnames) = (SELECT count(*) FROM pg_catalog.pg_attribute a
                 WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = '')
        FROM pg_catalog.pg_publication_tables p
        JOIN pg_catalog.pg_namespace n ON n.nspname = p.schemaname
        JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = p.tablename
        WHERE p.pubname = $1
        """,
        [name]
      )

    Map.new(result.rows, fn
      [schema, table, [_ | _] = columns, true] -> {{schema, table}, columns}
      _ -> exit(:unsupported_publication)
    end)
  end

  defp identifier(name), do: "\"" <> String.replace(name, "\"", "\"\"") <> "\""

  @doc false
  def handle_data(<<?w, _::64, wal::64, _::64, data::binary>>, s) do
    case PgOutput.decode(data, s) do
      {:commit, _, lsn, s} when lsn <= s.info.applied_lsn ->
        {:noreply, [feedback(s.info.applied_lsn)], s}

      {:commit, records, lsn, s} ->
        info = %{s.info | applied_lsn: lsn, lag_bytes: max(0, wal - lsn)}
        Server.deliver(s.owner, records, info, :transaction)
        {:noreply, [feedback(lsn)], %{s | info: info}}

      s ->
        {:noreply, s}
    end
  end

  def handle_data(<<?k, wal::64, _::64, reply>>, s) do
    lsn = s.info.applied_lsn
    info = %{s.info | lag_bytes: max(0, wal - lsn)}
    Server.deliver(s.owner, [], info)
    {:noreply, if(reply == 1, do: [feedback(lsn)], else: []), %{s | info: info}}
  end

  def handle_data(:done, _), do: {:disconnect, :replication_ended}

  @epoch DateTime.to_unix(~U[2000-01-01 00:00:00Z], :microsecond)
  defp feedback(lsn) do
    clock = System.system_time(:microsecond) - @epoch
    <<?r, lsn::64, lsn::64, lsn::64, clock::64, 0>>
  end
end
