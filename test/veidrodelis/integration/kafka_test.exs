defmodule Veidrodelis.KafkaTest do
  use ExUnit.Case, async: false
  use CommandMatchers
  alias Veidrodelis, as: V
  import ProjectionHelpers

  @brokers [{"127.0.0.1", 19092}]

  defmodule Users do
    @behaviour Vdr.Kafka.Projection
    def init(_), do: {:ok, 0}

    def handle_record(r, _, n),
      do: {:ok, [{0, {:set, r.key, r.value}}, {0, {:set, "seen", to_string(n + 1)}}], n + 1}

    def handle_tombstone(r, _, n), do: {:ok, [{0, {:del, [r.key]}}], n + 1}
  end

  defmodule Delayed do
    @behaviour Vdr.Kafka.Projection
    def init(opts), do: {:ok, opts[:owner]}

    def handle_replay_end(:initializing, owner) do
      send(owner, :caught_up)
      {:ok, [{1, {:set, "boundary", "yes"}}], :waiting}
    end

    def handle_record(r, :initializing, :waiting),
      do: {:ready, [{1, {:set, r.key, r.value}}], :done}

    def handle_tombstone(_, _, state), do: {:ok, [], state}
  end

  defmodule Boundary do
    @behaviour Vdr.Kafka.Projection
    def init(opts), do: {:ready, opts[:owner]}

    def handle_record(record, :ready, owner) do
      send(owner, {:record, record})

      if record.value == "pause" do
        receive do
          :continue -> :ok
        after
          5000 -> raise "replay timed out"
        end
      end

      {:ok, [], owner}
    end

    def handle_tombstone(_, _, owner), do: {:ok, [], owner}

    def handle_replay_end(:ready, owner) do
      send(owner, :boundary)
      {:ok, [], owner}
    end
  end

  defp kafka do
    topic = unique()

    {:ok, client} =
      KafkaEx.start_link_worker(:no_name, brokers: @brokers, consumer_group: :no_consumer_group)

    {:ok, _} = KafkaEx.API.create_topic(client, topic, num_partitions: 2, replication_factor: 1)

    assert_within 5000 do
      assert {:ok, [%{partitions: [_, _] = partitions}]} =
               KafkaEx.API.topics_metadata(client, [topic])

      for partition <- partitions do
        assert partition.leader >= 0
        assert {:ok, 0} = KafkaEx.API.latest_offset(client, topic, partition.partition_id)
      end
    end

    on_exit(fn ->
      {:ok, cleanup} =
        KafkaEx.start_link_worker(:no_name, brokers: @brokers, consumer_group: :no_consumer_group)

      KafkaEx.API.delete_topic(cleanup, topic)
      GenServer.stop(cleanup)
    end)

    {client, topic}
  end

  defmodule MissingTombstone do
    def init(_), do: {:ok, nil}
    def handle_record(_, _, state), do: {:ok, [], state}
  end

  test "Kafka requires a tombstone callback" do
    assert_raise ArgumentError, ~r/handle_tombstone/, fn ->
      V.start_link(id: :bad, backend: {:kafka, [callback_module: MissingTombstone]})
    end
  end

  test "Kafka replays all partitions independently and distinguishes empty values from tombstones" do
    {client, topic} = kafka()

    for {partition, k, v} <- [{0, "x", "old"}, {0, "x", "new"}, {1, "y", ""}] do
      assert {:ok, _} = KafkaEx.API.produce_one(client, topic, partition, v, key: k)
    end

    for id <- [:one, :two] do
      pid = start(id, :kafka, Users, brokers: @brokers, topic: topic)

      assert_within 5000 do
        assert {:ok, %{phase: :streaming}} = V.Kafka.status(pid)
        assert V.ready?(pid)
        assert {:ok, "new"} = V.get(id, 0, "x")
        assert {:ok, ""} = V.get(id, 0, "y")
      end
    end

    assert {:ok, _} = KafkaEx.API.produce_one(client, topic, 0, nil, key: "x")

    assert_within 5000 do
      for id <- [:one, :two] do
        assert {:ok, nil} = V.get(id, 0, "x")
        assert {:ok, %{0 => 3, 1 => 1}} = V.Kafka.get_offsets(id)
        assert {:ok, %{0 => 0, 1 => 0}} = V.Kafka.get_lag(id)
      end
    end
  end

  test "Kafka replay end can defer publication even on an empty topic" do
    {client, topic} = kafka()
    pid = start(:delayed, :kafka, Delayed, brokers: @brokers, topic: topic)
    assert_receive :caught_up, 5000
    refute V.ready?(pid)
    {:ok, _} = KafkaEx.API.produce_one(client, topic, 1, "Alice", key: "name")

    assert_within 5000 do
      assert {:ok, "Alice"} = V.get(:delayed, 1, "name")
      assert {:ok, "yes"} = V.get(:delayed, 1, "boundary")
    end

    refute_received :caught_up
  end

  test "Kafka preserves duplicate headers and calls replay end before concurrent live writes" do
    {client, topic} = kafka()
    headers = for v <- ~w(a b), do: KafkaEx.Messages.Header.new("tag", v)
    {:ok, _} = KafkaEx.API.produce_one(client, topic, 0, "pause", key: "k", headers: headers)
    pid = start(:boundary, :kafka, Boundary, brokers: @brokers, topic: topic)
    assert_receive {:record, %{headers: [{"tag", "a"}, {"tag", "b"}]}}, 5000
    {:ok, _} = KafkaEx.API.produce_one(client, topic, 1, "live", key: "l")
    send(pid, :continue)
    assert_receive event, 5000
    assert event == :boundary
    assert_receive {:record, %{value: "live", offset: 0}}, 5000
    refute_received :boundary
  end

  @tag :fuzz
  test "random Kafka overwrites, deletes and reconnects agree with a map" do
    {client, topic} = kafka()
    pid = start(:churn, :kafka, Users, brokers: @brokers, topic: topic, max_bytes: 4096)

    assert_within 5000 do
      assert V.ready?(pid)
    end

    Enum.reduce(1..8, {%{}, %{0 => 0, 1 => 0}}, fn round, {expected, offsets} ->
      {expected, offsets} =
        Enum.reduce(0..1, {expected, offsets}, fn p, {map, pos} ->
          records =
            for _ <- 1..50 do
              key = "#{p}:#{:rand.uniform(8)}"
              value = Enum.random([nil, "", Integer.to_string(:rand.uniform(1000))])
              %{key: key, value: value}
            end

          {:ok, _} = KafkaEx.API.produce(client, topic, p, records)
          map = Enum.reduce(records, map, &Map.put(&2, &1.key, &1.value))
          {map, Map.update!(pos, p, &(&1 + length(records)))}
        end)

      if round == 4, do: Process.exit(:sys.get_state(pid).worker, :shutdown)

      assert_within 5000 do
        assert V.Kafka.get_offsets(pid) == {:ok, offsets}
        for {key, value} <- expected, do: assert(V.get(:churn, 0, key) == {:ok, value})
      end

      {expected, offsets}
    end)
  end
end
