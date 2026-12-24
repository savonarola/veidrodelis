defmodule Veidrodelis.Kafka do
  @moduledoc """
  Follow all partitions of one compacted topic with `backend: {:kafka, options}`.
  Set `:brokers`, `:topic` and a `Vdr.Kafka.Projection` callback module.
  Each instance tracks its own next offsets in memory. It never joins a group.
  """
  alias Vdr.Projection.Server
  alias KafkaEx.API
  @compile {:no_warn_undefined, [KafkaEx, API, KafkaEx.Messages.Fetch]}

  @doc "Return the next applied offset for each partition."
  @spec get_offsets(term()) :: map() | {:error, :wrong_backend}
  def get_offsets(id), do: field(id, :offsets)

  @doc "Return partition lag in offsets at the last fetch."
  @spec get_lag(term()) :: map() | {:error, :wrong_backend}
  def get_lag(id), do: field(id, :lag)

  @doc "Return connection phase, fixed replay targets, applied positions and lag."
  @spec status(term()) :: map() | {:error, :wrong_backend}
  def status(id), do: Vdr.Projection.diagnostic(id, :kafka, :diagnostics)

  defp field(id, key) do
    case status(id) do
      {:error, _} = error -> error
      info -> Map.get(info, key, %{})
    end
  end

  @doc false
  def validate!(opts) do
    unless Code.ensure_loaded?(KafkaEx), do: raise(ArgumentError, "add :kafka_ex to use Kafka")

    opts =
      Keyword.validate!(opts, [
        :brokers,
        :topic,
        :use_ssl,
        :ssl_options,
        :auth,
        max_bytes: 1_048_576,
        poll_interval: 50,
        delete_retention_ms: 86_400_000
      ])

    unless is_binary(opts[:topic]) and opts[:topic] != "" and match?([_ | _], opts[:brokers]) and
             Enum.all?(opts[:brokers], fn
               {host, port} -> is_binary(host) and host != "" and port in 1..65535
               _ -> false
             end),
           do: raise(ArgumentError, "expected a Kafka topic and nonempty brokers")

    for key <- [:max_bytes, :poll_interval, :delete_retention_ms] do
      unless is_integer(opts[key]) and opts[key] > 0, do: raise(ArgumentError, "invalid #{key}")
    end

    opts
  end

  @doc false
  def run(owner, opts, previous, _) do
    config =
      Keyword.take(opts, [:brokers, :use_ssl, :ssl_options, :auth]) ++
        [
          consumer_group: :no_consumer_group,
          initial_topics: [opts[:topic]],
          allow_auto_topic_creation: false
        ]

    {:ok, client} = KafkaEx.start_link_worker(:no_name, config)
    topic = opts[:topic]
    identity = metadata(client, topic)
    partitions = elem(identity, 1)

    earliest =
      Map.new(partitions, fn p ->
        {:ok, n} = API.earliest_offset(client, topic, p)
        {p, n}
      end)

    # Fetch exposes the last stable offset under the same isolation as replay.
    ends =
      Map.new(partitions, fn p ->
        batch = read(client, opts, p, earliest[p])
        {p, limit(batch)}
      end)

    resume =
      previous[:identity] == identity and
        now() - Enum.min(Map.values(previous.caught_up)) < opts[:delete_retention_ms] and
        Enum.all?(previous.offsets, fn {p, n} -> earliest[p] <= n and n <= ends[p] end)

    info =
      if resume do
        previous
      else
        if previous != %{}, do: :ok = Server.rebuild(owner)

        %{
          identity: identity,
          offsets: earliest,
          targets: ends,
          lag: %{},
          phase: :replaying,
          caught_up: Map.new(partitions, &{&1, now()})
        }
      end

    Server.deliver(owner, [], info)
    poll(owner, client, opts, info, now())
  end

  defp now, do: System.monotonic_time(:millisecond)

  defp metadata(client, topic) do
    {:ok, meta} = API.metadata(client, [topic], api_version: 10, allow_auto_topic_creation: false)
    entry = Map.fetch!(meta.topics, topic)
    [_ | _] = ids = Enum.sort(Map.keys(entry.partition_leaders))
    {entry.topic_id, ids}
  end

  defp poll(owner, client, opts, info, checked) do
    checked =
      if now() - checked >= 10_000 do
        unless metadata(client, opts[:topic]) == info.identity, do: exit(:partition_change)
        now()
      else
        checked
      end

    next =
      Enum.reduce(elem(info.identity, 1), info, fn p, acc ->
        fetch(owner, client, opts, p, acc)
      end)

    next =
      if next.phase == :replaying and
           Enum.all?(next.targets, fn {p, n} -> next.offsets[p] >= n end) do
        ready = %{next | phase: :streaming}
        Server.deliver(owner, [:handle_replay_end], ready)
        ready
      else
        next
      end

    if next.offsets == info.offsets, do: Process.sleep(opts[:poll_interval])
    poll(owner, client, opts, next, checked)
  end

  defp read(client, opts, partition, offset) do
    case API.fetch(client, opts[:topic], partition, offset,
           max_wait_time: 0,
           max_bytes: opts[:max_bytes],
           isolation_level: 1
         ) do
      {:ok, batch} -> batch
      {:error, reason} -> exit(reason)
    end
  end

  defp limit(batch),
    do: min(batch.last_stable_offset || batch.high_watermark, batch.high_watermark)

  defp fetch(owner, client, opts, partition, info) do
    offset = info.offsets[partition]
    batch = read(client, opts, partition, offset)

    if batch.aborted_transactions not in [nil, []], do: exit(:aborted_transaction)

    limit =
      if info.phase == :replaying,
        do: min(limit(batch), info.targets[partition]),
        else: limit(batch)

    next = min(KafkaEx.Messages.Fetch.next_offset(batch), limit)
    if next < offset, do: exit(:offset_out_of_range)

    if now() - info.caught_up[partition] >= opts[:delete_retention_ms],
      do: exit(:replay_expired)

    records =
      for r <- batch.records, r.offset >= offset and r.offset < next do
        unless is_binary(r.key), do: exit(:null_key)

        %Vdr.Kafka.Record{
          partition: partition,
          topic: opts[:topic],
          key: r.key,
          value: r.value,
          offset: r.offset,
          timestamp: r.timestamp,
          headers: Enum.map(r.headers || [], &{&1.key, &1.value})
        }
      end

    updated = %{
      info
      | offsets: Map.put(info.offsets, partition, next),
        lag: Map.put(info.lag, partition, limit(batch) - next),
        caught_up:
          if(next == limit(batch),
            do: Map.put(info.caught_up, partition, now()),
            else: info.caught_up
          )
    }

    Server.deliver(owner, records, updated)
    updated
  end
end
