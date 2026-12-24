defmodule Veidrodelis.Postgres do
  @moduledoc """
  Project a PostgreSQL 15+ publication. Supply `:publication`, `:slot`, a
  `Vdr.Postgres.Projection` module and Postgrex connection options.

  Each connection owns a temporary logical slot. Reconnection starts a new
  consistent snapshot. PostgreSQL releases the old slot when the session ends.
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
    defstruct [:projection_pid, :opts, :config, :decoder, :info]

    @type t :: %__MODULE__{
            projection_pid: pid(),
            opts: keyword(),
            config: keyword(),
            decoder: PgOutput.t() | nil,
            info: map()
          }
  end

  @doc "Return the slot, phase, snapshot row count, applied LSN and observed WAL lag in bytes."
  @spec status(term()) :: Vdr.Projection.diagnostic(status())
  def status(id), do: Vdr.Projection.diagnostic(id, :postgres)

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
  def recovery(_, _), do: :rebuild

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

  @impl true
  def start_link(projection_pid, opts, _progress, _interval) do
    config =
      Keyword.take(opts, @connection) ++
        [parameters: [DateStyle: "ISO", TimeZone: "UTC", bytea_output: "hex"]]

    Connection.start_link(
      __MODULE__,
      {projection_pid, opts, config},
      [sync_connect: false] ++ config
    )
  end

  @doc "Initialize the replication connection before creating its temporary slot."
  def init({projection_pid, opts, config}) do
    {:ok,
     %State{
       projection_pid: projection_pid,
       opts: opts,
       config: config,
       info: %{slot: opts[:slot], phase: :snapshot, rows: 0, applied_lsn: nil, lag_bytes: nil}
     }}
  end

  @doc "Ask PostgreSQL for a temporary logical slot and its exported snapshot."
  def handle_connect(state) do
    {:query,
     "CREATE_REPLICATION_SLOT #{state.opts[:slot]} TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')",
     state}
  end

  @doc "Copy the exported snapshot and start replication from its consistent point."
  def handle_result([%{rows: [[_, point, snapshot, "pgoutput"]]}], state) do
    {:ok, lsn} = Connection.decode_lsn(point)
    true = Regex.match?(~r/\A[0-9A-Fa-f-]+\z/, snapshot)
    Server.deliver!(state.projection_pid, [], state.info)
    {tables, info} = copy_snapshot(state, snapshot)
    info = %{info | phase: :streaming, applied_lsn: lsn}
    Server.deliver!(state.projection_pid, [:event_snapshot_end], info)

    sql =
      "START_REPLICATION SLOT #{state.opts[:slot]} LOGICAL #{point} (proto_version '1', publication_names '#{state.opts[:publication]}')"

    decoder = %PgOutput{
      tables: tables,
      transaction_limit: state.opts[:transaction_limit],
      transaction_bytes: state.opts[:transaction_bytes]
    }

    {:stream, sql, [], %{state | decoder: decoder, info: info}}
  end

  def handle_result(_, _), do: {:disconnect, :slot_creation_failed}

  defp copy_snapshot(state, snapshot) do
    {:ok, pid} = Postgrex.start_link(state.config)

    try do
      {:ok, result} =
        Postgrex.transaction(
          pid,
          &copy_tables(&1, state, snapshot),
          timeout: state.opts[:snapshot_timeout]
        )

      result
    after
      GenServer.stop(pid)
    end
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
