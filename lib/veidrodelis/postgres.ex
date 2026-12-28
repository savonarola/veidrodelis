defmodule Veidrodelis.Postgres do
  @moduledoc """
  Project a PostgreSQL 15+ publication. Supply `:publication`, `:slot`, a
  `Vdr.Postgres.Projection` module and Postgrex connection options.

  `:slot_type` defaults to `:temporary`. Each connection takes a new snapshot.
  Set `slot_type: :persistent` to resume after a connection loss. Dedicate
  the named slot to this projection. A fresh process replaces an inactive
  `pgoutput` slot in the same database. The projection tries to drop its
  slot on shutdown. Persistent slots retain WAL during downtime.
  """
  alias Postgrex.ReplicationConnection, as: Connection
  @behaviour Vdr.Projection.Backend
  alias Vdr.Projection.Server
  alias Vdr.Postgres.{PgOutput, Record}
  @compile {:no_warn_undefined, [Postgrex, Connection]}

  @type status :: %{
          required(:phase) => :connecting | :snapshot | :streaming | :disconnected,
          required(:error) => atom() | nil,
          optional(:slot) => binary(),
          optional(:rows) => non_neg_integer(),
          optional(:applied_lsn) => non_neg_integer() | nil,
          optional(:lag_bytes) => non_neg_integer() | nil
        }

  defmodule State do
    @moduledoc false
    defstruct [:projection_pid, :opts, :config, :decoder, :info, :previous, :step, :cleanup]

    @type t :: %__MODULE__{
            projection_pid: pid() | nil,
            opts: keyword(),
            config: keyword() | nil,
            decoder: PgOutput.t() | nil,
            info: map(),
            previous: map() | nil,
            step: :identify | :lock | :inspect | :drop | :create | nil,
            cleanup: {tuple(), Range.t()} | nil
          }
  end

  @doc "Return the slot, phase, snapshot row count, applied LSN and observed WAL lag in bytes."
  @spec status(term()) :: Vdr.Projection.diagnostic(status())
  def status(id) do
    with {:ok, info} <- Vdr.Projection.diagnostic(id, :postgres) do
      {:ok, Map.delete(info, :source)}
    end
  end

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
  @impl true
  def required_callbacks, do: [init: 1, handle_record: 3]

  @impl true
  def recovery(_, :diverged), do: :rebuild
  def recovery(_, :valid), do: :resume

  @impl true
  def dispatch(callback, :event_snapshot_end, status, state) do
    if function_exported?(callback, :handle_snapshot_end, 2) do
      callback.handle_snapshot_end(status, state)
    else
      {:ready, [], state}
    end
  end

  def dispatch(callback, %Record{} = record, status, state),
    do: callback.handle_record(record, status, state)

  @impl true
  def validate!(opts) do
    opts =
      Keyword.validate!(
        opts,
        @connection ++
          [
            :slot,
            :publication,
            slot_type: :temporary,
            snapshot_batch: 500,
            snapshot_timeout: 300_000,
            transaction_limit: 100_000,
            transaction_bytes: 64 * 1024 * 1024
          ]
      )

    unless opts[:slot_type] in [:temporary, :persistent],
      do: raise(ArgumentError, "expected :temporary or :persistent for :slot_type")

    for key <- [:slot, :publication] do
      unless is_binary(opts[key]) and Regex.match?(~r/\A[a-z_][a-z0-9_]{0,62}\z/, opts[key]),
        do: raise(ArgumentError, "expected a lowercase PostgreSQL identifier for #{key}")
    end

    for key <- [:snapshot_batch, :snapshot_timeout, :transaction_limit, :transaction_bytes] do
      unless is_integer(opts[key]) and opts[key] > 0, do: raise(ArgumentError, "invalid #{key}")
    end

    opts
  end

  @impl true
  def start_link(projection_pid, opts, progress, _interval) do
    config =
      Keyword.take(opts, @connection) ++
        [parameters: [DateStyle: "ISO", TimeZone: "UTC", bytea_output: "hex"]]

    Connection.start_link(
      __MODULE__,
      {projection_pid, opts, config, progress},
      [sync_connect: false] ++ config
    )
  end

  @impl true
  def cleanup(opts, {source, start}, progress) do
    last = progress[:applied_lsn] || start
    config = Keyword.take(opts, @connection)

    # The projection traps exits. Bound the entire connection and command
    # sequence, including DNS, authentication and waiting for PostgreSQL.
    case Connection.start_link(
           __MODULE__,
           {:cleanup, opts, source, start..last},
           [sync_connect: false] ++ config
         ) do
      {:ok, pid} ->
        receive do
          {:EXIT, ^pid, :normal} -> :ok
          {:EXIT, ^pid, reason} when is_atom(reason) -> {:error, reason}
          {:EXIT, ^pid, _} -> {:error, :connection_failed}
        after
          1750 ->
            Process.exit(pid, :kill)
            {:error, :timeout}
        end

      {:error, _} ->
        {:error, :connection_failed}
    end
  end

  @doc "Initialize the replication connection with the last locally committed progress."
  def init({:cleanup, opts, source, range}) do
    {:ok, %State{opts: opts, info: %{}, cleanup: {source, range}}}
  end

  def init({projection_pid, opts, config, progress}) do
    {:ok,
     %State{
       projection_pid: projection_pid,
       opts: opts,
       config: config,
       previous: progress,
       info: %{slot: opts[:slot], phase: :snapshot, rows: 0, applied_lsn: nil, lag_bytes: nil}
     }}
  end

  @doc "Check persistent slot continuity or start a new temporary snapshot."
  def handle_connect(state) do
    case state.opts[:slot_type] do
      :temporary ->
        if state.previous != %{}, do: :ok = Server.rebuild(state.projection_pid)
        create_slot(state)

      :persistent ->
        {:query, "IDENTIFY_SYSTEM", %{state | step: :identify}}
    end
  end

  @doc "Resume the committed projection or copy a new exported snapshot."
  def handle_result([%{rows: [[system, timeline, _, database]]}], %{
        step: :identify,
        cleanup: {source, _}
      })
      when source != {system, timeline, database}, do: {:disconnect, :source_changed}

  def handle_result([%{rows: [[system, timeline, _, database]]}], %{step: :identify} = state) do
    info = Map.put(state.info, :source, {system, timeline, database})
    slot = state.opts[:slot]

    # Hold the lock on this replication session across slot creation, the
    # snapshot and streaming. A persistent slot is inactive during the copy.
    {:query, "SELECT pg_try_advisory_lock(hashtextextended('veidrodelis:#{slot}', 0))::text",
     %{state | info: info, step: :lock}}
  end

  def handle_result([%{rows: [["false"]]}], %{step: :lock}), do: {:disconnect, :slot_busy}

  def handle_result([%{rows: [["true"]]}], %{step: :lock} = state) do
    sql = """
    SELECT CASE WHEN active THEN 'active'
                WHEN temporary OR two_phase OR slot_type <> 'logical' OR plugin <> 'pgoutput'
                  OR database <> current_database() THEN 'incompatible'
                WHEN wal_status = 'lost' OR restart_lsn IS NULL
                  OR confirmed_flush_lsn IS NULL
                  OR to_jsonb(s)->>'invalidation_reason' IS NOT NULL THEN 'lost'
                ELSE 'valid' END,
           confirmed_flush_lsn::text
    FROM pg_catalog.pg_replication_slots s WHERE slot_name = '#{state.opts[:slot]}'
    """

    {:query, sql, %{state | step: :inspect}}
  end

  def handle_result([%{rows: [["active", _]]}], %{step: :inspect}), do: {:disconnect, :slot_busy}

  def handle_result([%{rows: [["incompatible", _]]}], %{step: :inspect}),
    do: {:disconnect, :incompatible_slot}

  def handle_result([%{rows: []}], %{step: :inspect, cleanup: {_, _}}), do: {:disconnect, :normal}

  def handle_result([%{rows: [[_, confirmed]]}], %{step: :inspect, cleanup: {_, range}} = state) do
    with true <- is_binary(confirmed),
         {:ok, lsn} <- Connection.decode_lsn(confirmed),
         true <- lsn in range do
      drop_slot(state)
    else
      _ -> {:disconnect, :slot_changed}
    end
  end

  def handle_result([%{rows: [["valid", confirmed]]}], %{step: :inspect} = state) do
    {:ok, confirmed} = Connection.decode_lsn(confirmed)
    source = state.info.source

    case state.previous do
      %{phase: :streaming, source: ^source, applied_lsn: lsn} = info
      when is_integer(lsn) and confirmed <= lsn ->
        {:ok, point} = Connection.encode_lsn(lsn)
        tables = with_connection(state, &publication(&1, state.opts[:publication]))
        Server.deliver!(state.projection_pid, [], info)
        stream(state, tables, info, point)

      _ ->
        replace_slot(state)
    end
  end

  def handle_result([%{rows: [["lost", _]]}], %{step: :inspect} = state), do: replace_slot(state)

  def handle_result([%{rows: []}], %{step: :inspect} = state) do
    reset_projection(state)
    create_slot(state)
  end

  def handle_result([%{command: _}], %{step: :drop, cleanup: {_, _}}), do: {:disconnect, :normal}
  def handle_result([%{command: _}], %{step: :drop} = state), do: create_slot(state)

  def handle_result([%{rows: [[_, point, snapshot, "pgoutput"]]}], %{step: :create} = state) do
    {:ok, lsn} = Connection.decode_lsn(point)

    if state.opts[:slot_type] == :persistent do
      :ok = Server.claim(state.projection_pid, {state.info.source, lsn})
    end

    true = Regex.match?(~r/\A[0-9A-Fa-f-]+\z/, snapshot)
    Server.deliver!(state.projection_pid, [], state.info)
    {tables, info} = copy_snapshot(state, snapshot)
    info = %{info | phase: :streaming, applied_lsn: lsn}
    Server.deliver!(state.projection_pid, [:event_snapshot_end], info)
    stream(state, tables, info, point)
  end

  def handle_result(_, _), do: {:disconnect, :slot_creation_failed}

  defp reset_projection(state) do
    if state.previous != %{}, do: :ok = Server.rebuild(state.projection_pid, :invalidate)
  end

  defp replace_slot(state) do
    reset_projection(state)
    drop_slot(state)
  end

  defp drop_slot(state) do
    {:query, "DROP_REPLICATION_SLOT #{state.opts[:slot]}", %{state | step: :drop}}
  end

  defp create_slot(state) do
    mode = if state.opts[:slot_type] == :temporary, do: "TEMPORARY ", else: ""

    {:query,
     "CREATE_REPLICATION_SLOT #{state.opts[:slot]} #{mode}LOGICAL pgoutput (SNAPSHOT 'export')",
     %{state | step: :create}}
  end

  defp stream(state, tables, info, point) do
    sql =
      "START_REPLICATION SLOT #{state.opts[:slot]} LOGICAL #{point} (proto_version '1', publication_names '#{state.opts[:publication]}')"

    decoder = %PgOutput{
      tables: tables,
      transaction_limit: state.opts[:transaction_limit],
      transaction_bytes: state.opts[:transaction_bytes]
    }

    {:stream, sql, [], %{state | decoder: decoder, info: info}}
  end

  defp with_connection(state, fun) do
    {:ok, pid} = Postgrex.start_link(state.config)

    try do
      fun.(pid)
    after
      GenServer.stop(pid)
    end
  end

  defp copy_snapshot(state, snapshot) do
    with_connection(state, fn pid ->
      {:ok, result} =
        Postgrex.transaction(
          pid,
          &copy_tables(&1, state, snapshot),
          timeout: state.opts[:snapshot_timeout]
        )

      result
    end)
  end

  defp copy_tables(conn, state, snapshot) do
    Postgrex.query!(conn, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY", [])
    Postgrex.query!(conn, "SET TRANSACTION SNAPSHOT '#{snapshot}'", [])
    Postgrex.query!(conn, "SET LOCAL row_security = off", [])
    tables = publication(conn, state.opts[:publication])
    info = Enum.reduce(tables, state.info, &copy_table(conn, state, &1, &2))
    {tables, info}
  end

  defp copy_table(conn, state, {{schema, table}, columns}, info) do
    fields = Enum.map_join(columns, ", ", &text_field/1)
    query = "SELECT #{fields} FROM ONLY #{identifier(schema)}.#{identifier(table)}"

    Postgrex.stream(conn, query, [], max_rows: state.opts[:snapshot_batch])
    |> Enum.reduce(info, fn result, info ->
      events =
        for row <- result.rows do
          %Record{
            op: :snapshot,
            schema: schema,
            table: table,
            new: Map.new(Enum.zip(columns, row))
          }
        end

      info = %{info | rows: info.rows + length(events)}
      Server.deliver!(state.projection_pid, events, info)
      info
    end)
  end

  defp text_field(column) do
    name = identifier(column)
    "CASE WHEN #{name} IS NULL THEN NULL ELSE pg_catalog.format('%s', #{name}) END"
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

  @doc "Decode WAL changes and acknowledge only committed local transactions."
  def handle_data(<<?w, _::64, wal::64, _::64, data::binary>>, state) do
    case PgOutput.decode(data, state.decoder) do
      {:commit, _, lsn, decoder} when lsn <= state.info.applied_lsn ->
        {:noreply, [feedback(state.info.applied_lsn)], %{state | decoder: decoder}}

      {:commit, records, lsn, decoder} ->
        info = %{state.info | applied_lsn: lsn, lag_bytes: max(0, wal - lsn)}
        Server.deliver!(state.projection_pid, records, info, :transaction)
        {:noreply, [feedback(lsn)], %{state | info: info, decoder: decoder}}

      decoder ->
        {:noreply, %{state | decoder: decoder}}
    end
  end

  def handle_data(<<?k, wal::64, _::64, reply>>, state) do
    lsn = state.info.applied_lsn
    info = %{state.info | lag_bytes: max(0, wal - lsn)}
    Server.deliver!(state.projection_pid, [], info)
    {:noreply, if(reply == 1, do: [feedback(lsn)], else: []), %{state | info: info}}
  end

  def handle_data(:done, _), do: {:disconnect, :replication_ended}

  @epoch DateTime.to_unix(~U[2000-01-01 00:00:00Z], :microsecond)
  defp feedback(lsn) do
    clock = System.system_time(:microsecond) - @epoch
    <<?r, lsn::64, lsn::64, lsn::64, clock::64, 0>>
  end
end
