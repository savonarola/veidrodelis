defmodule Vdr.TS do
  @moduledoc false

  use Rustler,
    otp_app: :veidrodelis,
    crate: :vdr_ts_nif,
    mode: if(Mix.env() == :test, do: :debug, else: :release)

  @spec create(keyword()) :: reference()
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

  @spec destroy(reference()) :: :ok
  def destroy(_storage), do: :erlang.nif_error(:nif_not_loaded)

  @spec tx(reference(), [tuple()]) :: [term()]
  def tx(storage, commands), do: tx(storage, commands, false)

  @spec tx(reference(), [tuple()], boolean()) :: [term()]
  def tx(_storage, _commands, _fail_closed), do: :erlang.nif_error(:nif_not_loaded)

  @spec lua_load(reference(), binary()) ::
          {:ok, Veidrodelis.lua_compiled_script()} | {:error, term()}
  def lua_load(_storage, _script), do: :erlang.nif_error(:nif_not_loaded)

  @spec watch_prefix_tree_create() :: reference()
  def watch_prefix_tree_create(), do: :erlang.nif_error(:nif_not_loaded)

  @spec watch_prefix_tree_insert(reference(), non_neg_integer(), binary(), integer()) :: :ok
  def watch_prefix_tree_insert(_tree, _db, _prefix, _idx), do: :erlang.nif_error(:nif_not_loaded)

  @spec watch_prefix_tree_delete(reference(), non_neg_integer(), binary(), integer()) :: :ok
  def watch_prefix_tree_delete(_tree, _db, _prefix, _idx), do: :erlang.nif_error(:nif_not_loaded)

  @spec watch_prefix_tree_lookup(reference(), non_neg_integer(), binary()) :: [integer()]
  def watch_prefix_tree_lookup(_tree, _db, _key), do: :erlang.nif_error(:nif_not_loaded)

  @spec read_tx(reference(), non_neg_integer(), [tuple()]) :: {:ok, [term()]} | {:error, term()}
  def read_tx(storage, db, commands) when is_list(commands) do
    read_tx_commands(storage, db, commands)
  end

  @spec read_tx(reference(), non_neg_integer(), binary() | Veidrodelis.lua_compiled_script()) ::
          {:ok, term()} | {:error, term()}
  def read_tx(storage, db, script) when is_binary(script) or is_reference(script) do
    read_tx_lua(storage, db, script)
  end

  @spec read_tx_lua(reference(), non_neg_integer(), binary() | Veidrodelis.lua_compiled_script()) ::
          {:ok, term()} | {:error, term()}
  defp read_tx_lua(_storage, _db, _script_or_bytecode),
    do: :erlang.nif_error(:nif_not_loaded)

  @spec read_tx_commands(reference(), non_neg_integer(), [tuple()]) ::
          {:ok, [term()]} | {:error, term()}
  defp read_tx_commands(_storage, _db, _commands),
    do: :erlang.nif_error(:nif_not_loaded)
end
