defmodule Vdr.MQTT.Projection do
  @moduledoc "Translate MQTT publications. The application decides when to publish the view."
  alias Vdr.Projection, as: P
  @callback init(keyword()) :: P.initial()
  @callback handle_record(Vdr.MQTT.Record.t(), P.status(), term()) :: P.result()
end
