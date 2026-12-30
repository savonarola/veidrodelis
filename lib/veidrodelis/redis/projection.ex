defmodule Vdr.Redis.Projection do
  @moduledoc """
  Apply Redis snapshots and replicated commands to projection storage.
  Keep an open `MULTI` across partial resynchronization until `EXEC`.
  """
  @behaviour Vdr.Redis.Callback
  alias Vdr.Projection.Storage
  require Logger

  defstruct [
    :storage,
    :transaction_limit,
    :on_write_error,
    tx_buffer: [],
    transaction_size: 0,
    in_transaction: false
  ]

  @type t :: %__MODULE__{
          storage: Storage.t(),
          transaction_limit: pos_integer(),
          on_write_error: :log | :resync,
          tx_buffer: list(),
          transaction_size: non_neg_integer(),
          in_transaction: boolean()
        }

  def start_link(opts) do
    id = Keyword.fetch!(opts, :id)
    policy = Keyword.get(opts, :on_write_error, :resync)
    limit = Keyword.get(opts, :transaction_limit, 100_000)
    unless policy in [:log, :resync], do: raise(ArgumentError, "invalid on_write_error")

    unless is_integer(limit) and limit > 0,
      do: raise(ArgumentError, "transaction_limit must be positive")

    lua_opts = Keyword.take(opts, [:lua_instruction_limit, :lua_memory_limit])
    storage = Keyword.get_lazy(opts, :storage, &Vdr.TS.default_storage/0)

    if storage != :memory and (Keyword.has_key?(opts, :command_filter) or policy != :resync),
      do:
        raise(
          ArgumentError,
          "persistent Redis projections require unfiltered replication and :resync"
        )

    source = {id, opts[:host] || "localhost", opts[:port] || 6379}
    lua_opts = Keyword.put(lua_opts, :storage, Storage.options(storage, :redis, source))
    Vdr.TS.lua_limits(lua_opts)

    redis_opts =
      Keyword.take(opts, [
        :host,
        :port,
        :sentinel,
        :username,
        :password,
        :ssl,
        :ssl_opts,
        :reconnect,
        :reconnect_delay_ms,
        :max_reconnect_delay_ms,
        :command_filter,
        :ack_interval_ms
      ])

    callback_opts = [
      id: id,
      on_write_error: policy,
      transaction_limit: limit,
      lua_opts: lua_opts,
      # Custom filters expect post_handle to observe the applied commands.
      buffered: not Keyword.has_key?(opts, :command_filter)
    ]

    Vdr.Redis.Replica.start_link(
      [
        commit_interval: Vdr.TS.Committer.interval(opts),
        callback_module: __MODULE__,
        callback_opts: callback_opts,
        vdr: id
      ] ++ redis_opts
    )
  end

  @impl true
  def init(opts) do
    id = Keyword.fetch!(opts, :id)
    Logger.metadata(vdr: id)
    lua_opts = Keyword.get(opts, :lua_opts, [])
    buffered = Keyword.get(opts, :buffered, false)

    with {:ok, storage} <- Storage.init(id, :redis, lua_opts, buffered) do
      {:ok,
       %__MODULE__{
         storage: storage,
         on_write_error: Keyword.get(opts, :on_write_error, :resync),
         transaction_limit: Keyword.get(opts, :transaction_limit, 100_000)
       }}
    end
  end

  @impl true
  def handle_snapshot_start(state) do
    {:ok, storage} = Storage.begin_rebuild(state.storage)
    {:ok, reset_transaction(state, storage)}
  end

  @impl true
  def handle_snapshot_end(state) do
    {:ok, storage} = Storage.declare_ready(state.storage)
    {:ok, %{state | storage: storage}}
  end

  @impl true
  def handle_call(state, message) do
    {:reply, reply, storage} = Storage.handle_call(state.storage, message)
    {:reply, reply, %{state | storage: storage}}
  end

  @impl true
  def handle_info(state, message) do
    {:noreply, storage} = Storage.handle_info(state.storage, message)
    {:noreply, %{state | storage: storage}}
  end

  @impl true
  def handle_destroy(state), do: Storage.destroy(state.storage)

  @impl true
  def handle_commands(state, commands), do: process_commands(commands, state)

  def restore(%{storage: %{recovered: {true, progress, bytes}}} = state) do
    %{repl_id: id, offset: offset, db: db} = progress
    {open, buffer} = :erlang.binary_to_term(bytes, [:safe])
    storage = Storage.restored(state.storage, true)

    {%{
       state
       | storage: storage,
         in_transaction: open,
         tx_buffer: buffer,
         transaction_size: length(buffer)
     }, id, offset, db}
  end

  def restore(state), do: {state, nil, 0, 0}

  def persist(state, id, offset, db) do
    progress = %{repl_id: id, offset: offset, db: db}
    bytes = :erlang.term_to_binary({state.in_transaction, state.tx_buffer})

    case Storage.persist(state.storage, progress, bytes) do
      {:ok, storage} ->
        {:ok, %{state | storage: storage}}

      {:error, reason} ->
        request_resync(state, %{db: db, command: "COMMIT", keys: [], reason: reason})
    end
  end

  defp process_commands([], %{in_transaction: true} = state), do: {:ok, state}
  defp process_commands([], state), do: flush_tx_buffer(state)

  defp process_commands([%{command: {boundary}} | rest], state)
       when boundary in [:multi, :exec] do
    with {:ok, state} <- flush_tx_buffer(state) do
      process_commands(rest, %{state | in_transaction: boundary == :multi, transaction_size: 0})
    end
  end

  defp process_commands([%{db: db, command: cmd} | rest], state) do
    if state.in_transaction and state.transaction_size >= state.transaction_limit do
      with {:ok, state} <- commit(state) do
        request_resync(state, failure_metadata(db, cmd, :transaction_limit))
      end
    else
      size = if state.in_transaction, do: state.transaction_size + 1, else: 0

      process_commands(rest, %{
        state
        | tx_buffer: [{db, cmd} | state.tx_buffer],
          transaction_size: size
      })
    end
  end

  defp reset_transaction(state, storage) do
    %{state | storage: storage, tx_buffer: [], in_transaction: false, transaction_size: 0}
  end

  defp request_resync(state, metadata) do
    storage = Storage.invalidate(state.storage)
    {:resync, {:divergence, metadata}, reset_transaction(state, storage)}
  end

  defp convert_command(_db, {:flushall}), do: {0, {:flushall}}
  defp convert_command(_db, {:swapdb, db1, db2}), do: {0, {:swapdb, db1, db2}}
  # The primary propagates HDEL when a hash field expires.
  defp convert_command(_db, {:hpexpireat, _, _, _, _}), do: nil
  defp convert_command(_db, {:hpersist, _, _}), do: nil
  defp convert_command(_db, {:ignored, _}), do: nil
  defp convert_command(db, command) when is_tuple(command), do: {db, command}
  defp convert_command(_db, _command), do: nil

  defp flush_tx_buffer(%{tx_buffer: []} = state), do: {:ok, state}

  defp flush_tx_buffer(state) do
    commands =
      for {db, command} <- Enum.reverse(state.tx_buffer),
          converted = convert_command(db, command),
          do: converted

    policy = state.on_write_error

    result =
      Storage.project(
        state.storage,
        commands,
        policy == :resync,
        &check_results(&1, &2, &3, policy)
      )

    finish(%{state | tx_buffer: []}, result)
  end

  @doc "Commit staged commands before advancing the replication offset."
  @spec commit(t()) :: {:ok, t()} | {:resync, term(), t()}
  def commit(%{storage: %{pending: []}} = state), do: {:ok, state}

  def commit(state) do
    policy = state.on_write_error
    finish(state, Storage.commit(state.storage, &check_results(&1, &2, &3, policy)))
  end

  defp finish(state, {:ok, storage}), do: {:ok, %{state | storage: storage}}
  defp finish(state, {:error, metadata}), do: request_resync(state, metadata)

  defp check_results(storage, [], [], _), do: {:ok, storage}

  defp check_results(storage, [{db, cmd} | commands], [{:ok, _} | results], policy) do
    Storage.notify(storage, db, cmd)
    check_results(storage, commands, results, policy)
  end

  defp check_results(storage, [{db, cmd} | commands], [{:error, reason} | results], policy) do
    metadata = failure_metadata(db, cmd, reason)

    if policy == :resync do
      {:error, metadata}
    else
      Logger.error("Replicated write failed: #{inspect(metadata)}")

      :telemetry.execute(
        [:veidrodelis, :divergence],
        %{count: 1},
        Map.put(metadata, :resync_delay_ms, nil)
      )

      check_results(storage, commands, results, policy)
    end
  end

  defp failure_metadata(db, {:generic, [name | args]}, reason) do
    name = String.upcase(name, :ascii)

    keys =
      case {name, args} do
        {cmd, [key | _]} when cmd in ~w(RESTORE PFADD) -> [key]
        {cmd, keys} when cmd in ~w(PFMERGE PFCOUNT) -> keys
        {"GEOSEARCHSTORE", [dest, src | _]} -> [dest, src]
        {cmd, [key | _]} when cmd in ~w(SORT GEORADIUS) -> [key]
        _ -> []
      end

    %{db: db, command: name, keys: keys, reason: reason}
  end

  defp failure_metadata(db, command, reason)
       when is_tuple(command) and is_atom(elem(command, 0)) do
    %{
      db: db,
      command: command |> elem(0) |> Atom.to_string() |> String.upcase(),
      keys: Enum.filter(Storage.affected_keys(command), &is_binary/1),
      reason: reason
    }
  end

  defp failure_metadata(db, _, reason),
    do: %{db: db, command: "INVALID", keys: [], reason: reason}
end
