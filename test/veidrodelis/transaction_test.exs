defmodule Veidrodelis.TransactionTest do
  @moduledoc """
  Smoke tests for transaction support.

  The replication stream delimits atomic write batches with MULTI and EXEC.
  """

  use ExUnit.Case, async: false
  use CommandMatchers
  require Logger

  @redis_host "localhost"
  @redis_port 16378
  @id "vdr_tx_test"

  setup do
    {:ok, redis} = Redix.start_link(host: @redis_host, port: @redis_port)
    Redix.command!(redis, ["FLUSHALL"])
    {:ok, redis: redis}
  end

  describe "transactions" do
    test "stream metadata writes do not force a snapshot", %{redis: redis} do
      {:ok, _} = Veidrodelis.start_link(id: @id, backend: {:redis, [port: @redis_port]})

      assert_within 5000 do
        assert Veidrodelis.Redis.get_replication_state(@id) == :streaming
      end

      :ok =
        :telemetry.attach(@id, [:veidrodelis, :divergence], &__MODULE__.report_event/4, self())

      on_exit(fn -> :telemetry.detach(@id) end)

      assert ["1-0", "OK", "OK"] =
               Redix.pipeline!(redis, [
                 ~w(xadd metadata 1-0 field value),
                 ~w(xsetid metadata 2-0),
                 ~w(SET stream:barrier done)
               ])

      assert_within 1000 do
        assert {:ok, "done"} = Veidrodelis.get(@id, 0, "stream:barrier")
      end

      refute_received {:event, _}
    end

    @tag capture_log: true
    test "rapid divergences back off and stable streaming resets the delay", %{redis: redis} do
      pid = self()
      ref = make_ref()

      :ok =
        :telemetry.attach(
          ref,
          [:veidrodelis, :divergence],
          fn _, _, metadata, _ ->
            send(pid, {:divergence, metadata})
          end,
          nil
        )

      on_exit(fn -> :telemetry.detach(ref) end)
      Redix.command!(redis, ~w(SET source private-value))
      dump = Redix.command!(redis, ~w(DUMP source))

      {:ok, _} =
        Veidrodelis.start_link(
          id: @id,
          reconnect_delay_ms: 10,
          max_reconnect_delay_ms: 2000,
          backend: {:redis, [port: @redis_port]}
        )

      assert_within 5000 do
        assert Veidrodelis.Redis.get_replication_state(@id) == :streaming
      end

      :ok = Veidrodelis.watch(@id, 0, "restored", ref)

      for delay <- [10, 20, :reset] do
        if delay == :reset, do: Process.sleep(2100)
        expected = if delay == :reset, do: 10, else: delay
        Redix.command!(redis, ["RESTORE", "restored", 0, dump, "REPLACE"])

        assert_receive {:divergence,
                        %{
                          db: 0,
                          keys: ["restored"],
                          command: "RESTORE",
                          resync_delay_ms: ^expected
                        }},
                       1000

        assert Veidrodelis.Redis.get_replication_state(@id) == :diverged
        assert_receive {^ref, %Vdr.WatchEvent.Init{}}, 5000
      end
    end

    test "invalid projection options raise in the caller" do
      for {key, value} <- [
            transaction_limit: 0,
            on_write_error: :unknown,
            lua_instruction_limit: -1,
            lua_memory_limit: nil,
            lua_memory_limit: 1024 * 1024 - 1
          ] do
        assert_raise ArgumentError, fn ->
          Veidrodelis.start_link(
            if key in [:transaction_limit, :on_write_error],
              do: [id: @id, backend: {:redis, [{key, value}]}],
              else: [{key, value}, {:id, @id}, {:backend, {:redis, []}}]
          )
        end
      end
    end

    test "invalid write argument counts return errors without losing later writes" do
      storage = Vdr.TS.create()

      assert [{:error, _}, {:error, _}, {:error, _}, {:error, _}, {:ok, _}] =
               Vdr.TS.tx(storage, [
                 {0, {:set, "missing_value"}},
                 {0, {:flushall, "extra"}},
                 {0, {:copy, "missing_destination"}},
                 {0, {:zadd}},
                 {0, {:set, "valid", "value"}}
               ])

      assert {:ok, [{:ok, "value"}]} = Vdr.TS.read_tx(storage, 0, [{:get, "valid"}])
    end

    test "readers see both writes from each replicated Lua script together", %{redis: redis} do
      Redix.command!(redis, ~w(MSET left 0 right 0))

      {:ok, _} =
        Veidrodelis.start_link(id: @id, backend: {:redis, [host: @redis_host, port: @redis_port]})

      assert_within 5000 do
        assert {:ok, "0"} == Veidrodelis.get(@id, 0, "right")
      end

      script = "redis.call('set','left',ARGV[1]);redis.call('set','right',ARGV[1])"
      commands = for index <- 1..1000, do: ["EVAL", script, 0, index]
      writer = Task.async(fn -> Redix.pipeline!(redis, commands) end)
      deadline = System.monotonic_time(:millisecond) + 5000

      Enum.reduce_while(Stream.cycle([:read]), nil, fn _, _ ->
        assert {:ok, [{:ok, left}, {:ok, right}]} =
                 Veidrodelis.read_tx(@id, 0, [{:get, "left"}, {:get, "right"}])

        assert left == right
        assert System.monotonic_time(:millisecond) < deadline
        if right == "1000", do: {:halt, nil}, else: {:cont, nil}
      end)

      Task.await(writer)
    end

    @tag capture_log: true
    test "an unsupported write requests a full resync", %{redis: redis} do
      Redix.command!(redis, ~w(RPUSH sort:input 3 1 2))

      {:ok, _} =
        Veidrodelis.start_link(id: @id, backend: {:redis, [host: @redis_host, port: @redis_port]})

      assert_within 5000 do
        assert Veidrodelis.Redis.get_replication_state(@id) == :streaming
      end

      Redix.command!(redis, ~w(SORT sort:input STORE sort:output))

      assert_within 750 do
        assert {:error, :diverged} = Veidrodelis.lrange(@id, 0, "sort:output", 0, -1)
      end

      assert_within 5000 do
        assert {:ok, ["1", "2", "3"]} = Veidrodelis.lrange(@id, 0, "sort:output", 0, -1)
      end
    end

    @tag capture_log: true
    test "an oversized transaction forces a snapshot before reads resume", %{redis: redis} do
      handler = make_ref()

      :ok =
        :telemetry.attach(
          handler,
          [:veidrodelis, :divergence],
          &__MODULE__.report_event/4,
          self()
        )

      on_exit(fn -> :telemetry.detach(handler) end)

      {:ok, _} =
        Veidrodelis.start_link(
          id: @id,
          backend: {:redis, [host: @redis_host, port: @redis_port, transaction_limit: 1]}
        )

      assert_within 5000 do
        assert Veidrodelis.Redis.get_replication_state(@id) == :streaming
      end

      ref = make_ref()
      :ok = Veidrodelis.watch(@id, 0, "group:1", ref)
      Redix.pipeline!(redis, [["MULTI"], ~w(SET group:1 first), ~w(SET group:2 second), ["EXEC"]])

      assert_receive {:event,
                      %{reason: :transaction_limit, db: 0, command: "SET", keys: ["group:2"]}},
                     1000

      assert_within 1000 do
        assert {:error, :diverged} = Veidrodelis.get(@id, 0, "group:1")
        assert {:error, :diverged} = Veidrodelis.read_tx(@id, 0, "return 1")
      end

      assert_receive {^ref, %Vdr.WatchEvent.Init{}}, 5000
      assert {:ok, "first"} = Veidrodelis.get(@id, 0, "group:1")
      assert {:ok, "second"} = Veidrodelis.get(@id, 0, "group:2")
      refute_received {^ref, %Vdr.WatchEvent.Update{}}
    end

    for policy <- [:log, :resync] do
      @tag capture_log: true
      test "a rejected write uses the #{policy} policy", %{redis: redis} do
        Redix.command!(redis, ~w(SET value one))

        filter = %Vdr.RedisStream.CommandFilter{
          pre_handle: fn
            %{command: {:append, key, value}} = cmd ->
              {:ok, %{cmd | command: {:lpush, key, [value]}}}

            cmd ->
              {:ok, cmd}
          end
        }

        {:ok, _} =
          Veidrodelis.start_link(
            id: @id,
            backend:
              {:redis,
               [
                 host: @redis_host,
                 port: @redis_port,
                 command_filter: filter,
                 on_write_error: unquote(policy)
               ]}
          )

        assert_within 5000 do
          assert Veidrodelis.Redis.get_replication_state(@id) == :streaming
        end

        ref = make_ref()
        :ok = Veidrodelis.watch(@id, 0, "value", ref)
        Redix.pipeline!(redis, [~w(APPEND value two), ~w(SET barrier yes)])

        if unquote(policy) == :resync do
          assert_within 1000 do
            assert {:error, :diverged} = Veidrodelis.get(@id, 0, "value")
          end

          assert_receive {^ref, %Vdr.WatchEvent.Init{}}, 5000
          assert {:ok, "onetwo"} = Veidrodelis.get(@id, 0, "value")
        else
          assert_within 1000 do
            assert {:ok, "yes"} = Veidrodelis.get(@id, 0, "barrier")
          end

          assert {:ok, "one"} = Veidrodelis.get(@id, 0, "value")
        end

        refute_received {^ref, %Vdr.WatchEvent.Update{}}
      end
    end

    @tag timeout: 15_000
    test "basic transaction with strings", %{redis: redis} do
      opts = [id: @id, backend: {:redis, [host: @redis_host, port: @redis_port]}]
      {:ok, vdr} = Veidrodelis.start_link(opts)

      assert_within 5000 do
        Veidrodelis.Redis.get_replication_state(vdr) == :streaming
      end

      # Execute transaction
      Redix.command!(redis, ["MULTI"])
      Redix.command!(redis, ["SET", "ts_key1", "ts_value1"])
      Redix.command!(redis, ["SET", "ts_key2", "ts_value2"])
      Redix.command!(redis, ["EXEC"])

      # Verify
      assert_within 2000 do
        assert {:ok, "ts_value1"} == Veidrodelis.get(@id, 0, "ts_key1")
        assert {:ok, "ts_value2"} == Veidrodelis.get(@id, 0, "ts_key2")
      end

      Veidrodelis.stop(vdr)
    end

    @tag timeout: 15_000
    test "transaction with mixed data types", %{redis: redis} do
      opts = [id: @id, backend: {:redis, [host: @redis_host, port: @redis_port]}]
      {:ok, vdr} = Veidrodelis.start_link(opts)

      assert_within 5000 do
        Veidrodelis.Redis.get_replication_state(vdr) == :streaming
      end

      # Execute transaction
      Redix.command!(redis, ["MULTI"])
      Redix.command!(redis, ["SET", "ts_str", "ts_value"])
      Redix.command!(redis, ["RPUSH", "ts_list", "elem1", "elem2"])
      Redix.command!(redis, ["SADD", "ts_set", "member1", "member2"])
      Redix.command!(redis, ["HSET", "ts_hash", "field1", "value1"])
      Redix.command!(redis, ["ZADD", "ts_zset", "1.0", "member1"])
      Redix.command!(redis, ["EXEC"])

      # Verify
      assert_within 3000 do
        assert {:ok, "ts_value"} == Veidrodelis.get(@id, 0, "ts_str")
        assert {:ok, 2} == Veidrodelis.llen(@id, 0, "ts_list")
        assert {:ok, 2} == Veidrodelis.scard(@id, 0, "ts_set")
        assert {:ok, 1} == Veidrodelis.hlen(@id, 0, "ts_hash")
        assert {:ok, 1} == Veidrodelis.zcard(@id, 0, "ts_zset")
      end

      assert {:ok, ["elem1", "elem2"]} == Veidrodelis.lrange(@id, 0, "ts_list", 0, -1)
      assert {:ok, "value1"} == Veidrodelis.hget(@id, 0, "ts_hash", "field1")

      Veidrodelis.stop(vdr)
    end
  end

  def report_event(_, _, metadata, pid), do: send(pid, {:event, metadata})
end
