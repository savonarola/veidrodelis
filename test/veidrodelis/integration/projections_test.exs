defmodule Veidrodelis.ProjectionsTest do
  use ExUnit.Case, async: false
  alias Veidrodelis, as: V

  test "reject missing backend and flat options" do
    assert_raise KeyError, fn -> V.start_link(id: :missing) end

    assert_raise ArgumentError, fn ->
      V.start_link(id: :bad, host: "foo", backend: {:redis, []})
    end
  end

  test "unknown projections return not found" do
    assert {:error, :not_found} = V.status(:missing)
    assert {:error, :not_found} = V.Kafka.get_offsets(:missing)
    assert {:error, :not_found} = V.Kafka.get_lag(:missing)
    assert {:error, :not_found} = V.Postgres.status(:missing)
    assert {:error, :not_found} = V.MQTT.get_connection_state(:missing)
    refute V.ready?(:missing)
  end
end
