defmodule Vdr.Projection.Backend do
  @moduledoc false
  require Logger

  @doc "List the application callbacks required by this backend."
  @callback required_callbacks() :: keyword(non_neg_integer())
  @doc "Validate backend options and supply defaults before starting the projection."
  @callback validate!(keyword()) :: keyword()
  @doc "Start a linked worker with the last committed source progress."
  @callback start_link(pid(), keyword(), map(), non_neg_integer()) ::
              {:ok, pid()} | {:error, term()}
  @doc "Choose how to recover after a worker exits or a projection fails."
  @callback recovery(term(), :valid | :diverged) :: :resume | :rebuild | :stop
  @doc "Release a resource claimed by this projection after stopping its worker."
  @callback cleanup(keyword(), term(), map()) :: :ok | {:error, atom()}
  @optional_callbacks cleanup: 3
  @doc "Dispatch one event to the application callback."
  @callback dispatch(module(), term(), Vdr.Projection.status(), term()) ::
              Vdr.Projection.result()

  @doc "Start a linked consumer loop. Keep credentials and records out of crash logs."
  def start_consumer(backend, consume) do
    {:ok,
     spawn_link(fn ->
       try do
         consume.()
       catch
         :exit, reason when is_atom(reason) ->
           exit(reason)

         :error, exception ->
           Logger.warning(
             "#{inspect(backend)} failed: #{inspect(Exception.normalize(:error, exception).__struct__)}"
           )

           exit(:source_error)

         _, _ ->
           exit(:shutdown)
       end

       exit(:shutdown)
     end)}
  end
end
