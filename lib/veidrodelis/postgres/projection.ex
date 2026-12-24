defmodule Vdr.Postgres.Projection do
  @moduledoc "Translate snapshot rows and committed transactions. Snapshot completion defaults to `{:ready, [], state}`."
  alias Vdr.Projection, as: P
  @callback init(keyword()) :: P.initial()
  @callback handle_record(Vdr.Postgres.Record.t(), P.status(), term()) :: P.result()
  @callback handle_snapshot_end(P.status(), term()) :: P.result()
  @optional_callbacks handle_snapshot_end: 2
end
