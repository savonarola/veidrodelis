defmodule Vdr.Postgres.Record do
  @moduledoc """
  A snapshot row or a logical change. Column names and text values are binaries.
  SQL NULL becomes `nil`. `:unchanged` marks a TOAST value omitted by PostgreSQL.
  Old rows can contain just the replica identity columns.
  """
  defstruct [:op, :schema, :table, :old, :new, :xid, :lsn, :cascade, :restart_identity]
  @type row :: %{binary() => binary() | nil | :unchanged}
  @type t :: %__MODULE__{
          op: :snapshot | :insert | :update | :delete | :truncate,
          schema: binary(),
          table: binary(),
          old: row() | nil,
          new: row() | nil,
          xid: integer() | nil,
          lsn: integer() | nil,
          cascade: boolean() | nil,
          restart_identity: boolean() | nil
        }
end
