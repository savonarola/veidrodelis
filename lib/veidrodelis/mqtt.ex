defmodule Veidrodelis.MQTT do
  @moduledoc """
  Subscribe to one MQTT 5 filter with `backend: {:mqtt, options}`.
  Supply `:topic_filter` and a `Vdr.MQTT.Projection` callback module.
  `:host`, `:port`, `:qos` default to `"localhost"`, `1883`, `1`.
  Pass subscription user properties as a list of binary pairs in `:user_properties`.
  """
  @compile {:no_warn_undefined, :emqtt}
  @behaviour Vdr.Projection.Backend
  alias Vdr.Projection.{Backend, Server}
  alias Vdr.MQTT.Record

  @type connection_state :: %{
          required(:phase) => :connecting | :streaming | :disconnected,
          required(:error) => atom() | nil,
          optional(:topic_filter) => binary(),
          optional(:qos) => 0..2
        }
  @doc "Return the connection phase, subscription filter and granted QoS when available."
  @spec get_connection_state(term()) :: Vdr.Projection.diagnostic(connection_state())
  def get_connection_state(id), do: Vdr.Projection.diagnostic(id, :mqtt)

  @impl true
  def required_callbacks, do: [init: 1, handle_record: 3]

  @impl true
  def recovery(_, :diverged), do: :stop
  def recovery(_, :valid), do: :resume

  @impl true
  def dispatch(callback, %Record{} = record, status, state),
    do: callback.handle_record(record, status, state)

  @impl true
  def validate!(opts) do
    opts =
      Keyword.validate!(opts, [
        :topic_filter,
        :clientid,
        :username,
        :password,
        :ssl,
        :ssl_opts,
        :keepalive,
        :connect_timeout,
        :clean_start,
        :properties,
        :user_properties,
        host: "localhost",
        port: 1883,
        qos: 1
      ])

    unless is_binary(opts[:topic_filter]) and opts[:topic_filter] != "" and opts[:qos] in 0..2,
      do: raise(ArgumentError, "expected an MQTT topic filter and QoS 0, 1 or 2")

    unless opts[:port] in 1..65535 and is_map(Keyword.get(opts, :properties, %{})),
      do: raise(ArgumentError, "invalid MQTT port or connection properties")

    pairs = Keyword.get(opts, :user_properties, [])

    unless is_list(pairs) and
             Enum.all?(pairs, &match?({k, v} when is_binary(k) and is_binary(v), &1)),
           do: raise(ArgumentError, "expected a list of MQTT user property pairs")

    opts
  end

  @impl true
  def start_link(projection_pid, opts, _, interval) do
    Backend.start_consumer(__MODULE__, fn -> subscribe(projection_pid, opts, interval) end)
  end

  defp subscribe(projection_pid, opts, interval) do
    config =
      opts
      |> Keyword.drop([:topic_filter, :qos, :user_properties])
      |> Keyword.update!(:host, &to_charlist/1)
      |> Keyword.update(
        :properties,
        %{"Receive-Maximum": 256},
        &Map.put_new(&1, :"Receive-Maximum", 256)
      )
      |> Keyword.merge(proto_ver: :v5, auto_ack: false)

    {:ok, client} = :emqtt.start_link(config)
    Process.monitor(client)
    {:ok, _} = :emqtt.connect(client)

    properties =
      case opts[:user_properties] do
        nil -> %{}
        pairs -> %{:"User-Property" => pairs}
      end

    {:ok, _, [qos]} = :emqtt.subscribe(client, properties, opts[:topic_filter], opts[:qos])
    unless qos in 0..2, do: exit(:subscription_rejected)
    info = %{phase: :streaming, topic_filter: opts[:topic_filter], qos: qos}
    Server.deliver!(projection_pid, [], info)
    consume(client, projection_pid, interval, info)
  end

  defp consume(client, projection_pid, interval, info) do
    receive do
      {:publish, message} ->
        batch = collect([message], 255, System.monotonic_time(:millisecond) + interval)
        records = Enum.map(batch, &struct(Record, &1))
        Server.deliver!(projection_pid, records, info)

        for msg <- batch do
          case msg.qos do
            0 -> :ok
            1 -> :emqtt.puback(client, msg.packet_id)
            2 -> :emqtt.pubcomp(client, msg.packet_id)
          end
        end

        consume(client, projection_pid, interval, info)

      {:DOWN, _, :process, ^client, _} ->
        exit(:disconnected)

      {:disconnected, _, _} ->
        exit(:disconnected)
    end
  end

  defp collect(batch, 0, _), do: Enum.reverse(batch)

  defp collect(batch, left, deadline) do
    receive do
      {:publish, message} -> collect([message | batch], left - 1, deadline)
    after
      max(0, deadline - System.monotonic_time(:millisecond)) -> Enum.reverse(batch)
    end
  end
end
