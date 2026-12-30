defmodule Vdr.Handle do
  defstruct [:callback_module, :handle_state, :pid, :backend]

  @type t :: %__MODULE__{
          callback_module: module(),
          handle_state: term(),
          pid: pid(),
          backend: Veidrodelis.backend() | nil
        }

  @doc false
  @spec publication(term()) :: Vdr.TS.storage() | :diverged | :not_ready | nil
  def publication(%__MODULE__{handle_state: %{ts_storage: _, diverged: true}}), do: :diverged
  def publication(%__MODULE__{handle_state: %{ts_storage: store, ready: true}}), do: store
  def publication(%__MODULE__{handle_state: %{ts_storage: _, ready: false}}), do: :not_ready
  def publication(_), do: nil
end
