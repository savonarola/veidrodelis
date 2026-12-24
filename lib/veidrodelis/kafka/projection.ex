defmodule Vdr.Kafka.Projection do
  @moduledoc "Translate Kafka records in partition order. Replay completion defaults to `{:ready, [], state}`."
  alias Vdr.Projection, as: P
  @callback init(keyword()) :: P.initial()
  @callback handle_record(Vdr.Kafka.Record.t(), P.status(), term()) :: P.result()
  @callback handle_tombstone(Vdr.Kafka.Record.t(), P.status(), term()) :: P.result()
  @callback handle_replay_end(P.status(), term()) :: P.result()
  @optional_callbacks handle_replay_end: 2
end
