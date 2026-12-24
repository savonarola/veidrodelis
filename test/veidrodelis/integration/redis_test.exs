defmodule Veidrodelis.RedisTest do
  use ExUnit.Case, async: false
  use CommandMatchers
  alias Veidrodelis, as: V

  test "Redis reports local availability separately from protocol state" do
    {:ok, pid} = V.start_link(id: :redis_status, backend: {:redis, [port: 16378]})
    assert :redis == V.backend(:redis_status)
    assert :redis == V.backend(pid)

    assert_within 5000 do
      assert :ready == V.status(pid)
      assert V.ready?(:redis_status)
      assert :streaming == V.Redis.get_replication_state(pid)
    end

    assert {:error, :wrong_backend} = V.Kafka.status(pid)
  end
end
