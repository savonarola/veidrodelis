defmodule Veidrodelis.MQTTTest do
  use ExUnit.Case, async: false
  use CommandMatchers
  alias Veidrodelis, as: V
  import ProjectionHelpers

  @mqtt [host: "127.0.0.1", port: 11883]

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
end
