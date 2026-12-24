defmodule Vdr.MQTT.Record do
  @moduledoc "A publication on the subscribed filter. The payload can be empty."
  defstruct [:topic, :payload, :qos, :retain, :dup, :properties]

  @type t :: %__MODULE__{
          topic: binary(),
          payload: binary(),
          qos: 0..2,
          retain: boolean(),
          dup: boolean(),
          properties: map()
        }
end
