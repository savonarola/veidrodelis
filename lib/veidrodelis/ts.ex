defmodule Vdr.TS do
  @moduledoc false

  @rocksdb Application.compile_env(:veidrodelis, :rocksdb, Mix.env() == :test)
  use Rustler,
    features: if(@rocksdb, do: ["rocksdb"], else: []),
    otp_app: :veidrodelis,
    crate: :vdr_ts_nif,
    env: [
      {"CARGO_PROFILE_RELEASE_LTO", "thin"},
      {"CARGO_PROFILE_RELEASE_CODEGEN_UNITS", "1"}
    ],
    mode: if(Mix.env() == :test, do: :debug, else: :release)

  # Rustler shares this file across Mix environments with different feature sets.
  @external_resource "priv/native/vdr_ts_nif" <>
                       if(match?({:win32, _}, :os.type()), do: ".dll", else: ".so")

  @type ticket :: reference() | {module(), reference()}
  @type storage :: reference() | {atom(), pid(), reference()}
  @type reader :: reference()
  @opaque publisher :: reference()
  @type source :: storage() | reader()
  @typep external :: {:external, {atom(), pid(), reference()}, reference()}

  @spec tuple_pack(tuple()) :: binary()
  def tuple_pack(_tuple), do: :erlang.nif_error(:nif_not_loaded)

  @spec tuple_unpack(binary()) :: tuple()
  def tuple_unpack(_bytes), do: :erlang.nif_error(:nif_not_loaded)

  if Mix.env() == :test do
    def default_storage do
      case Application.get_env(:veidrodelis, :storage_factory) do
        nil -> :memory
        factory -> factory.()
      end
    end
  else
    def default_storage, do: :memory
  end

  defp engine(:rocksdb), do: Vdr.TS.RocksDB.Engine

  def standalone(opts), do: create(opts, Vdr.TS.Committer.interval(opts))

  @spec create(keyword()) :: storage()
  def create(opts \\ []) do
    case create(opts, nil) do
      {:ok, store} -> store
      {:error, reason} -> raise ArgumentError, "cannot open storage: #{inspect(reason)}"
    end
  end

  defp create(opts, interval) do
    {instructions, memory} = lua_limits(opts)

    case Keyword.get_lazy(opts, :storage, &default_storage/0) do
      :memory ->
        store = create_storage(instructions, memory)
        if interval, do: Vdr.TS.Committer.start(store, interval)
        {:ok, store}

      {tag, config} ->
        if @rocksdb, do: engine(tag).create(config, opts), else: {:error, :rocksdb_disabled}
    end
  end

  def checkpoint({tag, _, _} = store), do: engine(tag).checkpoint(store)
  def reset({tag, _, _} = store, marker), do: engine(tag).reset(store, marker)

  def persist({tag, _, _} = store, commands, marker),
    do: engine(tag).persist(store, commands, marker)

  def lua_limits(opts) do
    instructions = Keyword.get(opts, :lua_instruction_limit, 1_000_000)
    memory = Keyword.get(opts, :lua_memory_limit, 64 * 1024 * 1024)

    for {name, value, min} <- [
          {:lua_instruction_limit, instructions, 1},
          {:lua_memory_limit, memory, 1024 * 1024}
        ] do
      unless is_integer(value) and value in min..0x7FFFFFFFFFFFFFFF,
        do: raise(ArgumentError, "#{name} must be an integer from #{min} to 2^63-1")
    end

    {instructions, memory}
  end

  defp create_storage(_instructions, _memory), do: :erlang.nif_error(:nif_not_loaded)

  @spec new_publisher() :: publisher()
  def new_publisher, do: :erlang.nif_error(:nif_not_loaded)

  @spec publish(publisher(), pid(), storage() | atom()) :: :ok
  def publish(_publisher, _owner, _state), do: :erlang.nif_error(:nif_not_loaded)

  @spec read_handle(publisher()) :: reader()
  def read_handle(_publisher), do: :erlang.nif_error(:nif_not_loaded)

  @spec disconnect(publisher()) :: boolean()
  def disconnect(_publisher), do: :erlang.nif_error(:nif_not_loaded)

  defp current_publication(_reader, _owner), do: :erlang.nif_error(:nif_not_loaded)

  # An external store reset can start while the caller runs a read in the other NIF.
  defp published(reader, owner, read) do
    result = read.()
    if current_publication(reader, owner), do: result, else: {:error, :not_ready}
  catch
    :exit, {:noproc, _} -> {:error, :not_connected}
    :exit, {:normal, _} -> {:error, :not_connected}
  end

  defmacro defread({name, _, [id, db | args]} = head) do
    values =
      Enum.map(args, fn
        {:\\, _, [arg, _default]} -> arg
        arg -> arg
      end)

    quote do
      def unquote(head) do
        case read_source(unquote(id)) do
          :not_connected -> {:error, :not_connected}
          source -> Vdr.TS.unquote(name)(source, unquote(db), unquote_splicing(values))
        end
      end
    end
  end

  # Keep the memory fast path free of command tuple allocations.
  for {arity, names} <- [
        {1, ~w(get first last llen smembers scard sunion sinter sdiff sintercard
               hgetall hkeys hvals hlen zcard)a},
        {2, ~w(next prev sismember smismember srandmember sfirst slast hget hmget
               hexists hstrlen hfirst hlast zscore zrank zrevrank zfirst zlast)a},
        {3, ~w(lrange snext sprev hrandfield hnext hprev znext zprev)a},
        {4, ~w(zrange zrangebyscore)a}
      ],
      name <- names do
    nif = :"try_#{name}"
    args = Macro.generate_arguments(arity, __MODULE__)
    arg_types = List.duplicate(quote(do: term()), arity)
    ignored = List.duplicate(quote(do: _), arity)

    defp unquote(nif)(_source, _db, unquote_splicing(ignored)),
      do: :erlang.nif_error(:nif_not_loaded)

    @spec unquote(name)(source(), non_neg_integer(), unquote_splicing(arg_types)) ::
            {:ok, term()} | {:error, term()}
    def unquote(name)({tag, _, _} = source, db, unquote_splicing(args)) do
      engine(tag).direct(source, db, {unquote(name), unquote_splicing(args)})
    end

    def unquote(name)(source, db, unquote_splicing(args)) do
      case unquote(nif)(source, db, unquote_splicing(args)) do
        {:external, store, owner} ->
          published(source, owner, fn -> unquote(name)(store, db, unquote_splicing(args)) end)

        :busy ->
          wait_for_read(source, db, {unquote(name), unquote_splicing(args)})

        result ->
          result
      end
    end
  end

  defp wait_for_read(source, db, command) do
    commands = [command]

    case read_result(read_tx_wait(source, db, commands), source, db, commands) do
      {:ok, [result]} -> result
      {:error, _} = error -> error
    end
  end

  def close({tag, _, _} = store), do: engine(tag).destroy(store)

  def close(store) do
    pid = begin_close(store)
    if pid && Process.alive?(pid), do: GenServer.call(pid, {:close, store}, :infinity), else: :ok
  catch
    :exit, {:noproc, _} -> :ok
    :exit, _ -> {:error, :committer_down}
  end

  defp begin_close(_store), do: :erlang.nif_error(:nif_not_loaded)

  @spec destroy(storage()) :: :ok
  def destroy({tag, _, _} = store), do: engine(tag).destroy(store)
  def destroy(storage), do: destroy_memory(storage)
  defp destroy_memory(_storage), do: :erlang.nif_error(:nif_not_loaded)
  def rocks_open(_path, _direct, _cache, _jobs, _buffer), do: :erlang.nif_error(:nif_not_loaded)
  def rocks_handle(_db), do: :erlang.nif_error(:nif_not_loaded)
  def rocks_flush(_db), do: :erlang.nif_error(:nif_not_loaded)
  def rocks_sync_wal(_db), do: :erlang.nif_error(:nif_not_loaded)
  def rocks_reset(_db, _marker), do: :erlang.nif_error(:nif_not_loaded)
  def rocks_close(_db), do: :erlang.nif_error(:nif_not_loaded)
  def rocks_lua_new(_db, _instructions, _memory), do: :erlang.nif_error(:nif_not_loaded)
  def rocks_lua_compile(_db, _script), do: :erlang.nif_error(:nif_not_loaded)

  def rocks_lua_run(_db, _number, _script),
    do: :erlang.nif_error(:nif_not_loaded)

  def rocks_get(_db, _number, _key), do: :erlang.nif_error(:nif_not_loaded)
  def rocks_hmget(_db, _number, _key, _fields), do: :erlang.nif_error(:nif_not_loaded)

  def rocks_scan(_db, _number, _hash, _cursor, _count, _prefix),
    do: :erlang.nif_error(:nif_not_loaded)

  def rocks_commit(_db, _ops, _marker, _sync),
    do: :erlang.nif_error(:nif_not_loaded)

  def rocks_checkpoint(_db), do: :erlang.nif_error(:nif_not_loaded)
  def rocks_read_tx(_db, _number, _commands), do: :erlang.nif_error(:nif_not_loaded)

  def rocks_scan_rows(_db, _number, _window, _count), do: :erlang.nif_error(:nif_not_loaded)

  def rocks_batch(_db, _queue, _marker, _sync, _mode), do: :erlang.nif_error(:nif_not_loaded)
  def rocks_ticket(), do: :erlang.nif_error(:nif_not_loaded)
  def rocks_complete(_ticket, _result), do: :erlang.nif_error(:nif_not_loaded)
  def rocks_result(_ticket), do: :erlang.nif_error(:nif_not_loaded)
  def scan_scope(_query, _cursor), do: :erlang.nif_error(:nif_not_loaded)
  def match_rows(_rows, _query, _cursor, _limits), do: :erlang.nif_error(:nif_not_loaded)

  @spec tx(storage(), [tuple()]) :: [term()]
  def tx(storage, commands), do: tx(storage, commands, false)

  @spec tx(storage(), [tuple()], boolean()) :: [term()]
  def tx({tag, _, _} = store, commands, fail_closed),
    do: engine(tag).tx(store, commands, fail_closed)

  def tx(storage, commands, fail_closed), do: tx_memory(storage, commands, fail_closed)
  defp tx_memory(_storage, _commands, _fail_closed), do: :erlang.nif_error(:nif_not_loaded)

  @spec write(storage(), non_neg_integer(), tuple() | [tuple()] | binary() | reference()) ::
          {:ok, term()} | {:error, term()}
  def write({tag, _, _} = store, db, input), do: engine(tag).write(store, db, input)

  def write(store, db, commands) do
    case try_write(store, db, commands) do
      :busy -> buffered_write(store, db, commands)
      result -> result
    end
  end

  defp try_write(_store, _db, _commands), do: :erlang.nif_error(:nif_not_loaded)

  defp buffered_write(store, db, commands) do
    with {:ok, ticket} <- submit(store, db, commands),
         :ok <- Veidrodelis.await(ticket),
         do: Veidrodelis.result(ticket)
  end

  def submit({tag, _, _} = store, db, input), do: engine(tag).submit(store, db, input)

  def submit(store, db, input) do
    case stage(store, db, input, nil) do
      {:full, pid, epoch} ->
        send(pid, {:commit_now, store, epoch})
        with :ok <- Vdr.TS.Committer.wait(pid, epoch), do: submit(store, db, input)

      result ->
        result
    end
  end

  def set_committer(_store, _pid), do: :erlang.nif_error(:nif_not_loaded)

  def stage(store, db, input, replica) when is_list(input) and length(input) > 4096,
    do: stage_large(store, db, input, replica)

  def stage(store, db, input, replica) do
    case stage_small(store, db, input, replica) do
      :busy -> stage_large(store, db, input, replica)
      result -> result
    end
  end

  defp stage_small(_store, _db, _input, _replica), do: :erlang.nif_error(:nif_not_loaded)
  defp stage_large(_store, _db, _input, _replica), do: :erlang.nif_error(:nif_not_loaded)
  def take_commit_stats(_store), do: :erlang.nif_error(:nif_not_loaded)
  def commit(_store), do: :erlang.nif_error(:nif_not_loaded)
  def committed_epoch(_store), do: :erlang.nif_error(:nif_not_loaded)
  def completed({module, ticket}), do: module.completed(ticket)
  def completed(ticket), do: memory_completed(ticket)
  defp memory_completed(_ticket), do: :erlang.nif_error(:nif_not_loaded)
  def ticket_result({module, ticket}), do: module.ticket_result(ticket)
  def ticket_result(ticket), do: memory_ticket_result(ticket)
  defp memory_ticket_result(_ticket), do: :erlang.nif_error(:nif_not_loaded)

  @spec lua_load(source(), binary()) ::
          {:ok, Veidrodelis.lua_compiled_script()} | {:error, term()}
  def lua_load({tag, _, _} = store, script), do: engine(tag).lua_load(store, script)

  def lua_load(source, script) do
    with {:external, store, owner} <- lua_load_memory(source, script) do
      published(source, owner, fn -> lua_load(store, script) end)
    end
  end

  defp lua_load_memory(_source, _script), do: :erlang.nif_error(:nif_not_loaded)

  @spec watch_prefix_tree_create() :: reference()
  def watch_prefix_tree_create(), do: :erlang.nif_error(:nif_not_loaded)

  @spec watch_prefix_tree_insert(reference(), non_neg_integer(), binary(), integer()) :: :ok
  def watch_prefix_tree_insert(_tree, _db, _prefix, _idx), do: :erlang.nif_error(:nif_not_loaded)

  @spec watch_prefix_tree_delete(reference(), non_neg_integer(), binary(), integer()) :: :ok
  def watch_prefix_tree_delete(_tree, _db, _prefix, _idx), do: :erlang.nif_error(:nif_not_loaded)

  @spec watch_prefix_tree_lookup(reference(), non_neg_integer(), binary()) :: [integer()]
  def watch_prefix_tree_lookup(_tree, _db, _key), do: :erlang.nif_error(:nif_not_loaded)

  @spec read_tx(source(), non_neg_integer(), [tuple()]) :: {:ok, [term()]} | {:error, term()}
  def read_tx({tag, _, _} = store, db, input), do: engine(tag).read_tx(store, db, input)

  def read_tx(source, db, commands) when is_list(commands) do
    result =
      case read_tx_commands(source, db, commands) do
        :busy -> read_tx_wait(source, db, commands)
        reply -> reply
      end

    read_result(result, source, db, commands)
  end

  @spec read_tx(source(), non_neg_integer(), binary() | Veidrodelis.lua_compiled_script()) ::
          {:ok, term()} | {:error, term()}
  def read_tx(source, db, script) when is_binary(script) or is_reference(script) do
    read_result(read_tx_lua(source, db, script), source, db, script)
  end

  defp read_result({:external, store, owner}, source, db, input),
    do: published(source, owner, fn -> read_tx(store, db, input) end)

  defp read_result(result, _, _, _), do: result

  @spec read_tx_lua(source(), non_neg_integer(), binary() | Veidrodelis.lua_compiled_script()) ::
          {:ok, term()} | {:error, term()} | external()
  defp read_tx_lua(_source, _db, _script_or_bytecode),
    do: :erlang.nif_error(:nif_not_loaded)

  @spec read_tx_commands(source(), non_neg_integer(), [tuple()]) ::
          {:ok, [term()]} | {:error, term()} | external() | :busy
  defp read_tx_commands(_source, _db, _commands),
    do: :erlang.nif_error(:nif_not_loaded)

  @spec read_tx_wait(source(), non_neg_integer(), [tuple()]) ::
          {:ok, [term()]} | {:error, term()} | external()
  defp read_tx_wait(_source, _db, _commands), do: :erlang.nif_error(:nif_not_loaded)

  @spec compile_scan(map()) :: reference()
  def compile_scan(_query), do: :erlang.nif_error(:nif_not_loaded)

  @typep position :: binary() | integer() | {Veidrodelis.score(), binary()} | nil
  @spec match_page(
          source(),
          non_neg_integer(),
          reference() | map(),
          position(),
          {pos_integer() | nil, pos_integer() | nil}
        ) ::
          {:ok, list(), position(), reference() | map()} | {:error, term()}
  def match_page({tag, _, _} = store, db, query, cursor, limits),
    do: engine(tag).match_page(store, db, query, cursor, limits)

  def match_page(source, db, query, cursor, {_, batch} = limits) do
    result =
      if is_nil(batch) or batch > 512,
        do: :busy,
        else: try_match_page(source, db, query, cursor, limits)

    result =
      if result == :busy, do: match_page_wait(source, db, query, cursor, limits), else: result

    with {:external, store, owner} <- result do
      published(source, owner, fn -> match_page(store, db, query, cursor, limits) end)
    end
  end

  defp try_match_page(_source, _db, _query, _cursor, _limit),
    do: :erlang.nif_error(:nif_not_loaded)

  defp match_page_wait(_source, _db, _query, _cursor, _limit),
    do: :erlang.nif_error(:nif_not_loaded)
end
