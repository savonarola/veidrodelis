defmodule Vdr.Projection do
  @moduledoc """
  A callback returns `{:ok, operations, state}` to keep the current status
  or `{:ready, operations, state}` to publish after the writes commit.
  Return an empty list to update only the state. Each operation pairs a
  database number with a write command, for example `{0, {:set, "k", "v"}}`.
  """
  @type status :: :initializing | :ready
  @type op :: {Veidrodelis.db(), Veidrodelis.command()}
  @type result :: {:ok | :ready, [op()], term()} | {:error, term()}
  @type initial :: {:ok | :ready, term()} | {:error, term()}

  @type diagnostic(value) :: {:ok, value} | {:error, :wrong_backend | :not_found}

  @doc "Read progress from the requested backend by projection ID or PID."
  def diagnostic(target, backend, request \\ :diagnostics) do
    case Vdr.Registry.resolve(target) do
      {:ok, %{backend: ^backend, pid: pid}} -> {:ok, GenServer.call(pid, request)}
      {:ok, _} -> {:error, :wrong_backend}
      :not_found -> {:error, :not_found}
    end
  end
end
