defmodule ProjectionHelpers do
  @moduledoc false
  import ExUnit.Assertions
  alias Veidrodelis, as: V

  def unique, do: "vdr_" <> Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)

  def start(id, name, mod, opts) do
    opts = [callback_module: mod, callback_opts: [owner: self()]] ++ opts
    {:ok, pid} = V.start_link(id: id, backend: {name, opts}, reconnect_delay_ms: 100)
    assert V.backend(pid) == name
    assert V.backend(id) == name
    pid
  end
end
