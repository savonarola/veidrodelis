defmodule ReadLatency do
  def run([host, port, socket, key]) do
    opts = [host: host, port: String.to_integer(port)]
    {:ok, primary} = Redix.start_link(opts)
    {:ok, replica} = Redix.start_link(host: {:local, socket})
    {:ok, projection} = Veidrodelis.start_link(id: :latency, backend: {:redis, opts})
    wait_for_snapshot(projection, 600)

    expected = Redix.command!(primary, ["GET", key])
    unless is_binary(expected), do: raise("benchmark key must contain a string")
    measure("Redix TCP", expected, fn -> Redix.command!(primary, ["GET", key]) end)
    measure("Redix Unix socket", expected, fn -> Redix.command!(replica, ["GET", key]) end)

    measure("Veidrodelis", expected, fn ->
      {:ok, value} = Veidrodelis.get(:latency, 0, key)
      value
    end)
  end

  defp wait_for_snapshot(_, 0), do: raise("replication did not start")

  defp wait_for_snapshot(pid, attempts) do
    unless Veidrodelis.Redis.get_replication_state(pid) == :streaming do
      Process.sleep(100)
      wait_for_snapshot(pid, attempts - 1)
    end
  end

  defp measure(label, expected, read) do
    for _ <- 1..100, do: ^expected = read.()

    samples =
      for _ <- 1..10_000 do
        {us, ^expected} = :timer.tc(read)
        us
      end
      |> Enum.sort()

    IO.puts("#{label}: p50 #{Enum.at(samples, 4999)} µs, p99 #{Enum.at(samples, 9899)} µs")
  end
end

ReadLatency.run(System.argv())
