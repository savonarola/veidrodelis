defmodule Veidrodelis.Kafka do
  @moduledoc """
  Follow all partitions of one Kafka topic with `backend: {:kafka, options}`.
  The topic must retain enough records to rebuild the projection from scratch.
  Set `:brokers`, `:topic` and a `Vdr.Kafka.Projection` callback module.
  Each instance tracks its own next offsets in memory. It never joins a group.
  """
  @behaviour Vdr.Projection.Backend
  alias Vdr.Projection.{Backend, Server}
  alias Vdr.Kafka.Record
  alias KafkaEx.API
  @compile {:no_warn_undefined, [KafkaEx, API, KafkaEx.Messages.Fetch]}

  @type offsets :: %{non_neg_integer() => non_neg_integer()}
  @type status :: %{
          required(:phase) => :connecting | :replaying | :streaming | :disconnected,
          required(:error) => atom() | nil,
          optional(:offsets) => offsets(),
          optional(:targets) => offsets(),
          optional(:lag) => offsets()
        }

  @doc "Return the next applied offset for each partition."
  @spec get_offsets(term()) :: Vdr.Projection.diagnostic(offsets())
  def get_offsets(id), do: field(id, :offsets)

  @doc "Return partition lag in offsets at the last fetch."
  @spec get_lag(term()) :: Vdr.Projection.diagnostic(offsets())
  def get_lag(id), do: field(id, :lag)

  @doc "Return connection phase, fixed replay targets, applied positions and lag."
  @spec status(term()) :: Vdr.Projection.diagnostic(status())
  def status(id) do
    with {:ok, info} <- Vdr.Projection.diagnostic(id, :kafka) do
      {:ok, Map.take(info, [:phase, :error, :offsets, :targets, :lag])}
    end
  end

  defp field(id, key) do
    with {:ok, info} <- status(id), do: {:ok, Map.get(info, key, %{})}
  end

  @impl true
  def required_callbacks, do: [init: 1, handle_record: 3, handle_tombstone: 3]

  @impl true
  def recovery(_, :diverged), do: :rebuild

  def recovery(reason, _)
      when reason in [:partition_change, :replay_expired, :offset_out_of_range], do: :rebuild

  def recovery(_, _), do: :resume

  @impl true
  def dispatch(callback, :event_replay_end, status, state) do
    if function_exported?(callback, :handle_replay_end, 2) do
      callback.handle_replay_end(status, state)
    else
      {:ready, [], state}
    end
  end

  def dispatch(callback, %Record{value: nil} = record, status, state),
    do: callback.handle_tombstone(record, status, state)

  def dispatch(callback, %Record{} = record, status, state),
    do: callback.handle_record(record, status, state)

  @impl true
  def validate!(opts) do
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

  @impl true
  def start_link(projection_pid, opts, previous, _) do
    Backend.start_consumer(__MODULE__, fn -> consume(projection_pid, opts, previous) end)
  end

  defp consume(projection_pid, opts, previous) do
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
        Enum.all?(previous.caught_up, fn {_, at} ->
          (wall_time() - at) in 0..(opts[:delete_retention_ms] - 1)
        end) and
        Enum.all?(previous.offsets, fn {p, n} -> earliest[p] <= n and n <= ends[p] end)

    info =
      if resume do
        previous
      else
        if previous != %{}, do: :ok = Server.rebuild(projection_pid)

        %{
          identity: identity,
          offsets: earliest,
          targets: ends,
          lag: %{},
          phase: :replaying,
          caught_up: Map.new(partitions, &{&1, wall_time()})
        }
      end

    Server.deliver!(projection_pid, [], info)
    poll(projection_pid, client, opts, info, now())
  end

  defp now, do: System.monotonic_time(:millisecond)
  defp wall_time, do: System.system_time(:millisecond)

  defp metadata(client, topic) do
    {:ok, meta} = API.metadata(client, [topic], api_version: 10, allow_auto_topic_creation: false)
    entry = Map.fetch!(meta.topics, topic)
    [_ | _] = ids = Enum.sort(Map.keys(entry.partition_leaders))
    {entry.topic_id, ids}
  end

  defp poll(projection_pid, client, opts, info, checked) do
    checked =
      if now() - checked >= 10_000 do
        unless metadata(client, opts[:topic]) == info.identity, do: exit(:partition_change)
        now()
      else
        checked
      end

    next =
      Enum.reduce(elem(info.identity, 1), info, fn p, acc ->
        fetch(projection_pid, client, opts, p, acc)
      end)

    next =
      if next.phase == :replaying and
           Enum.all?(next.targets, fn {p, n} -> next.offsets[p] >= n end) do
        ready = %{next | phase: :streaming}
        Server.deliver!(projection_pid, [:event_replay_end], ready)
        ready
      else
        next
      end

    if next.offsets == info.offsets, do: Process.sleep(opts[:poll_interval])
    poll(projection_pid, client, opts, next, checked)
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

  defp fetch(projection_pid, client, opts, partition, info) do
    offset = info.offsets[partition]
    batch = read(client, opts, partition, offset)

    if batch.aborted_transactions not in [nil, []], do: exit(:aborted_transaction)

    limit =
      if info.phase == :replaying,
        do: min(limit(batch), info.targets[partition]),
        else: limit(batch)

    next = min(KafkaEx.Messages.Fetch.next_offset(batch), limit)
    if next < offset, do: exit(:offset_out_of_range)

    if wall_time() - info.caught_up[partition] >= opts[:delete_retention_ms],
      do: exit(:replay_expired)

    records =
      for r <- batch.records, r.offset >= offset and r.offset < next do
        unless is_binary(r.key), do: exit(:null_key)

        %Record{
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
            do: Map.put(info.caught_up, partition, wall_time()),
            else: info.caught_up
          )
    }

    Server.deliver!(projection_pid, records, updated)
    updated
  end
end
