defmodule Vdr.Kafka.Record do
  @moduledoc "A Kafka record. Only a null value represents a tombstone."
  defstruct [:topic, :partition, :offset, :key, :value, :timestamp, :headers]

  @type t :: %__MODULE__{
          topic: binary(),
          partition: non_neg_integer(),
          offset: non_neg_integer(),
          key: binary(),
          value: binary() | nil,
          timestamp: integer() | nil,
          headers: [{binary(), binary() | nil}]
        }
end
