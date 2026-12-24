defmodule Vdr.Projection do
  @moduledoc """
  A callback returns `{:ok, operations, state}` to keep the current status
  or `{:ready, operations, state}` to publish after the writes commit.
  Return an empty list to update only the state. Each operation pairs a
  database number with a write command, for example `{0, {:set, "k", "v"}}`.
  """
  @type status :: :initializing | :ready
  @type op :: {Veidrodelis.db(), Veidrodelis.command()}
  @type result :: {:ok | :ready, [op()], term()} | {:error, term()}
  @type initial :: {:ok | :ready, term()} | {:error, term()}

  @type diagnostic(value) :: {:ok, value} | {:error, :wrong_backend | :not_found}

  @doc "Read progress from the requested backend by projection ID or PID."
  def diagnostic(target, backend, request \\ :diagnostics) do
    case Vdr.Registry.resolve(target) do
      {:ok, %{backend: ^backend, pid: pid}} -> {:ok, GenServer.call(pid, request)}
      {:ok, _} -> {:error, :wrong_backend}
      :not_found -> {:error, :not_found}
    end
  end
end

defmodule Veidrodelis.Redis do
  @moduledoc "Redis and Valkey replication diagnostics. Pass the replica ID or PID."
  @doc "Return the current handshake, snapshot or streaming phase."
  @spec get_replication_state(term()) ::
          Vdr.RedisStream.Replica.replica_state() | {:error, :wrong_backend}
  def get_replication_state(id), do: query(id, :get_replication_state)

  @doc "Return the actual endpoint, including the server selected by Sentinel."
  @spec get_connected_to(term()) :: {:ok, {String.t(), non_neg_integer()}} | {:error, atom()}
  def get_connected_to(id), do: query(id, :connected_to)

  defp query(id, request) do
    case Vdr.Projection.diagnostic(id, :redis, request) do
      {:ok, result} -> result
      {:error, :not_found} -> raise "Veidrodelis instance with id #{inspect(id)} not found"
      {:error, :wrong_backend} = error -> error
    end
  end
end

defmodule Vdr.Kafka.Record do
  @moduledoc "A Kafka record. Only a null value represents a tombstone."
  defstruct [:topic, :partition, :offset, :key, :value, :timestamp, :headers]

  @type t :: %__MODULE__{
          topic: binary(),
          partition: non_neg_integer(),
          offset: non_neg_integer(),
          key: binary(),
          value: binary() | nil,
          timestamp: integer() | nil,
          headers: [{binary(), binary() | nil}]
        }
end

defmodule Vdr.Kafka.Projection do
  @moduledoc "Translate Kafka records in partition order. Replay completion defaults to `{:ready, [], state}`."
  alias Vdr.Projection, as: P
  @callback init(keyword()) :: P.initial()
  @callback handle_record(Vdr.Kafka.Record.t(), P.status(), term()) :: P.result()
  @callback handle_tombstone(Vdr.Kafka.Record.t(), P.status(), term()) :: P.result()
  @callback handle_replay_end(P.status(), term()) :: P.result()
  @optional_callbacks handle_replay_end: 2
end

defmodule Vdr.MQTT.Record do
  @moduledoc "A publication on the subscribed filter. The payload can be empty."
  defstruct [:topic, :payload, :qos, :retain, :dup, :properties]

  @type t :: %__MODULE__{
          topic: binary(),
          payload: binary(),
          qos: 0..2,
          retain: boolean(),
          dup: boolean(),
          properties: map()
        }
end

defmodule Vdr.MQTT.Projection do
  @moduledoc "Translate MQTT publications. The application decides when to publish the view."
  alias Vdr.Projection, as: P
  @callback init(keyword()) :: P.initial()
  @callback handle_record(Vdr.MQTT.Record.t(), P.status(), term()) :: P.result()
end

defmodule Vdr.Postgres.Record do
  @moduledoc """
  A snapshot row or a logical change. Column names and text values are binaries.
  SQL NULL becomes `nil`. `:unchanged` marks a TOAST value omitted by PostgreSQL.
  Old rows can contain just the replica identity columns.
  """
  defstruct [:op, :schema, :table, :old, :new, :xid, :lsn, :cascade, :restart_identity]
  @type row :: %{binary() => binary() | nil | :unchanged}
  @type t :: %__MODULE__{
          op: :snapshot | :insert | :update | :delete | :truncate,
          schema: binary(),
          table: binary(),
          old: row() | nil,
          new: row() | nil,
          xid: integer() | nil,
          lsn: integer() | nil,
          cascade: boolean() | nil,
          restart_identity: boolean() | nil
        }
end

defmodule Vdr.Postgres.Projection do
  @moduledoc "Translate snapshot rows and committed transactions. Snapshot completion defaults to `{:ready, [], state}`."
  alias Vdr.Projection, as: P
  @callback init(keyword()) :: P.initial()
  @callback handle_record(Vdr.Postgres.Record.t(), P.status(), term()) :: P.result()
  @callback handle_snapshot_end(P.status(), term()) :: P.result()
  @optional_callbacks handle_snapshot_end: 2
end
