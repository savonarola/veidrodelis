defmodule StreamFold do
  @behaviour Vdr.TS.RocksDB.Stream
  def init, do: 0
  def dump(n), do: <<n::64>>
  def load(<<n::64>>), do: {:ok, n}

  def handle_record(record, _, n) do
    if record.fields == [{"pause", "1"}] and :persistent_term.get(:crash_test, false) do
      Process.register(self(), :before_commit)

      receive do
        :resume -> :ok
      end
    end

    {:ok, [{0, {:set, "count", Integer.to_string(n + 1)}}, {0, {:rpush, "ids", [record.id]}}],
     n + 1}
  end
end
