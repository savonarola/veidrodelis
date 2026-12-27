defmodule Vdr.TS do
  @moduledoc false

  use Rustler,
    otp_app: :veidrodelis,
    crate: :vdr_ts_nif,
    env: [
      {"CARGO_PROFILE_RELEASE_LTO", "thin"},
      {"CARGO_PROFILE_RELEASE_CODEGEN_UNITS", "1"}
    ],
    mode: if(Mix.env() == :test, do: :debug, else: :release)

  @type storage :: reference()
  @type reader :: reference()
  @opaque publisher :: reference()
  @type source :: storage() | reader()

  @spec tuple_pack(tuple()) :: binary()
  def tuple_pack(_tuple), do: :erlang.nif_error(:nif_not_loaded)

  @spec tuple_unpack(binary()) :: tuple()
  def tuple_unpack(_bytes), do: :erlang.nif_error(:nif_not_loaded)

  @spec create(keyword()) :: storage()
  def create(opts \\ []) do
    {instructions, memory} = lua_limits(opts)
    create_storage(instructions, memory)
  end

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

  defmacro defread({name, _, [id, db | args]} = head) do
    values =
      Enum.map(args, fn
        {:\\, _, [arg, _default]} -> arg
        arg -> arg
      end)

    quote do
      def unquote(head) do
        case read_source(unquote(id)) do
          source when is_reference(source) ->
            Vdr.TS.unquote(name)(source, unquote(db), unquote_splicing(values))

          reason ->
            {:error, reason}
        end
      end
    end
  end

  # Only build a command tuple when the read must wait on a dirty scheduler.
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
    def unquote(name)(source, db, unquote_splicing(args)) do
      case unquote(nif)(source, db, unquote_splicing(args)) do
        :busy -> wait_for_read(source, db, {unquote(name), unquote_splicing(args)})
        result -> result
      end
    end
  end

  defp wait_for_read(source, db, command) do
    case read_tx_wait(source, db, [command]) do
      {:ok, [result]} -> result
      {:error, _} = error -> error
    end
  end

  @spec destroy(storage()) :: :ok
  def destroy(_storage), do: :erlang.nif_error(:nif_not_loaded)

  @spec tx(storage(), [tuple()]) :: [term()]
  def tx(storage, commands), do: tx(storage, commands, false)

  @spec tx(storage(), [tuple()], boolean()) :: [term()]
  def tx(_storage, _commands, _fail_closed), do: :erlang.nif_error(:nif_not_loaded)

  @spec write(storage(), non_neg_integer(), tuple() | [tuple()] | binary() | reference()) ::
          {:ok, term()} | {:error, term()}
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
  def completed(_ticket), do: :erlang.nif_error(:nif_not_loaded)
  def ticket_result(_ticket), do: :erlang.nif_error(:nif_not_loaded)

  @spec lua_load(source(), binary()) ::
          {:ok, Veidrodelis.lua_compiled_script()} | {:error, term()}
  def lua_load(_source, _script), do: :erlang.nif_error(:nif_not_loaded)

  @spec watch_prefix_tree_create() :: reference()
  def watch_prefix_tree_create(), do: :erlang.nif_error(:nif_not_loaded)

  @spec watch_prefix_tree_insert(reference(), non_neg_integer(), binary(), integer()) :: :ok
  def watch_prefix_tree_insert(_tree, _db, _prefix, _idx), do: :erlang.nif_error(:nif_not_loaded)

  @spec watch_prefix_tree_delete(reference(), non_neg_integer(), binary(), integer()) :: :ok
  def watch_prefix_tree_delete(_tree, _db, _prefix, _idx), do: :erlang.nif_error(:nif_not_loaded)

  @spec watch_prefix_tree_lookup(reference(), non_neg_integer(), binary()) :: [integer()]
  def watch_prefix_tree_lookup(_tree, _db, _key), do: :erlang.nif_error(:nif_not_loaded)

  @spec read_tx(source(), non_neg_integer(), [tuple()]) :: {:ok, [term()]} | {:error, term()}
  def read_tx(source, db, commands) when is_list(commands) do
    case read_tx_commands(source, db, commands) do
      :busy -> read_tx_wait(source, db, commands)
      result -> result
    end
  end

  @spec read_tx(source(), non_neg_integer(), binary() | Veidrodelis.lua_compiled_script()) ::
          {:ok, term()} | {:error, term()}
  def read_tx(source, db, script) when is_binary(script) or is_reference(script) do
    read_tx_lua(source, db, script)
  end

  @spec read_tx_lua(source(), non_neg_integer(), binary() | Veidrodelis.lua_compiled_script()) ::
          {:ok, term()} | {:error, term()}
  defp read_tx_lua(_source, _db, _script_or_bytecode),
    do: :erlang.nif_error(:nif_not_loaded)

  @spec read_tx_commands(source(), non_neg_integer(), [tuple()]) ::
          {:ok, [term()]} | {:error, term()} | :busy
  defp read_tx_commands(_source, _db, _commands),
    do: :erlang.nif_error(:nif_not_loaded)

  @spec read_tx_wait(source(), non_neg_integer(), [tuple()]) :: {:ok, [term()]} | {:error, term()}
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
  def match_page(source, db, query, cursor, {_, batch} = limits)
      when is_nil(batch) or batch > 512,
      do: match_page_wait(source, db, query, cursor, limits)

  def match_page(source, db, query, cursor, limit) do
    case try_match_page(source, db, query, cursor, limit) do
      :busy -> match_page_wait(source, db, query, cursor, limit)
      result -> result
    end
  end

  defp try_match_page(_source, _db, _query, _cursor, _limit),
    do: :erlang.nif_error(:nif_not_loaded)

  defp match_page_wait(_source, _db, _query, _cursor, _limit),
    do: :erlang.nif_error(:nif_not_loaded)
end
