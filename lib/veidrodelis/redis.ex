defmodule Veidrodelis.Redis do
  @moduledoc "Redis and Valkey replication diagnostics. Pass the replica ID or PID."
  @doc "Return the current handshake, snapshot or streaming phase."
  @spec get_replication_state(term()) ::
          Vdr.Redis.Replica.replica_state() | {:error, :wrong_backend}
  def get_replication_state(id), do: query(id, :get_replication_state)

  @doc "Return the actual endpoint, including the server selected by Sentinel."
  @spec get_connected_to(term()) :: {:ok, {String.t(), non_neg_integer()}} | {:error, atom()}
  def get_connected_to(id), do: query(id, :connected_to)

  defp query(id, request) do
    case Vdr.Projection.diagnostic(id, :redis, request) do
      {:ok, result} -> result
      {:error, :not_found} -> raise "Veidrodelis instance with id #{inspect(id)} not found"
      {:error, :wrong_backend} = error -> error
    end
  end
end
