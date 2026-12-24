defmodule Veidrodelis.MQTT do
  @moduledoc """
  Subscribe to one MQTT 5 filter with `backend: {:mqtt, options}`.
  Supply `:topic_filter` and a `Vdr.MQTT.Projection` callback module.
  `:host`, `:port`, `:qos` default to `"localhost"`, `1883`, `1`.
  Pass subscription user properties as a list of binary pairs in `:user_properties`.
  """
  @compile {:no_warn_undefined, :emqtt}
  alias Vdr.Projection.Server

  @doc "Return the connection phase, subscription filter and granted QoS when available."
  @spec get_connection_state(term()) :: map() | {:error, :wrong_backend}
  def get_connection_state(id), do: Vdr.Projection.diagnostic(id, :mqtt, :diagnostics)

  @doc false
  def validate!(opts) do
    unless Code.ensure_loaded?(:emqtt), do: raise(ArgumentError, "add :emqtt to use MQTT")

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

  @doc false
  def run(owner, opts, _, interval) do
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
    Server.deliver(owner, [], info)
    consume(client, owner, interval, info)
  end

  defp consume(client, owner, interval, info) do
    receive do
      {:publish, message} ->
        batch = collect([message], 255, System.monotonic_time(:millisecond) + interval)
        records = Enum.map(batch, &struct(Vdr.MQTT.Record, &1))
        Server.deliver(owner, records, info)

        for msg <- batch do
          case msg.qos do
            0 -> :ok
            1 -> :emqtt.puback(client, msg.packet_id)
            2 -> :emqtt.pubcomp(client, msg.packet_id)
          end
        end

        consume(client, owner, interval, info)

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
