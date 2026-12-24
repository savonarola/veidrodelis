defmodule Vdr.Projection.Source do
  @moduledoc false
  require Logger

  @doc "List the application callbacks required by this source."
  @callback required_callbacks() :: keyword(non_neg_integer())
  @doc "Validate source options and supply defaults before starting the projection."
  @callback validate!(keyword()) :: keyword()
  @doc "Start a linked worker with the last committed source progress."
  @callback start_link(pid(), keyword(), map(), non_neg_integer()) ::
              {:ok, pid()} | {:error, term()}
  @doc "Choose how to recover after a worker exits or a projection fails."
  @callback recovery(term(), :valid | :diverged) :: :resume | :rebuild | :stop
  @doc "Dispatch one event to the application callback."
  @callback translate(module(), term(), Vdr.Projection.status(), term()) ::
              Vdr.Projection.result()

  @doc "Start a linked consumer loop. Keep credentials and records out of crash logs."
  def start_consumer(source, consume) do
    {:ok,
     spawn_link(fn ->
       try do
         consume.()
       catch
         :exit, reason when is_atom(reason) ->
           exit(reason)

         :error, exception ->
           Logger.warning(
             "#{inspect(source)} failed: #{inspect(Exception.normalize(:error, exception).__struct__)}"
           )

           exit(:source_error)

         _, _ ->
           exit(:shutdown)
       end

       exit(:shutdown)
     end)}
  end

  @doc "Declare readiness at the end of replay unless the application overrides it."
  def complete(callback, function, status, user) do
    if function_exported?(callback, function, 2),
      do: apply(callback, function, [status, user]),
      else: {:ready, [], user}
  end
end
