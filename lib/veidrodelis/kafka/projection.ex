defmodule Vdr.Kafka.Projection do
  @moduledoc "Translate Kafka records in partition order. Replay completion defaults to `{:ready, [], state}`."
  alias Vdr.Projection, as: P
  @callback init(keyword()) :: P.initial()
  @callback handle_record(Vdr.Kafka.Record.t(), P.status(), term()) :: P.result()
  @callback handle_tombstone(Vdr.Kafka.Record.t(), P.status(), term()) :: P.result()
  @callback handle_replay_end(P.status(), term()) :: P.result()
  @doc "Serialize callback state for a persistent checkpoint."
  @callback dump(term()) :: binary()
  @doc "Restore callback state from a persistent checkpoint."
  @callback load(binary()) :: {:ok, term()} | {:error, term()}
  @optional_callbacks handle_replay_end: 2, dump: 1, load: 1
end
