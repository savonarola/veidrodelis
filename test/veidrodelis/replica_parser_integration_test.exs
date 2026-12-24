defmodule Vdr.RedisStream.ParserIntegrationTest do
  use ExUnit.Case, async: true

  @moduledoc """
  Integration tests for replica parser with realistic data.
  Tests the full flow: RDB header -> RDB snapshot -> Command streaming
  """

  describe "simple RESP parsing" do
    test "parses a single SET command in streaming mode" do
      parser = Vdr.RedisStream.Parser.create()

      # Feed minimal RDB first to get into streaming mode
      rdb_data = build_minimal_rdb()
      rdb_header = "$#{byte_size(rdb_data)}\r\n"
      {:ok, _, parser, _flags} = Vdr.RedisStream.Parser.data(parser, rdb_header <> rdb_data)

      # Single SET command
      cmd = "*3\r\n$3\r\nSET\r\n$4\r\nkey1\r\n$6\r\nvalue1\r\n"
      {:ok, commands, _parser, _flags} = Vdr.RedisStream.Parser.data(parser, cmd)

      assert length(commands) == 1
      assert match?([{0, {:set, "key1", "value1"}, _raw, _affected_keys}], commands)
    end

    test "parses two SET commands in streaming mode" do
      parser = Vdr.RedisStream.Parser.create()

      # Feed minimal RDB first
      rdb_data = build_minimal_rdb()

      {:ok, _, parser, _flags} =
        Vdr.RedisStream.Parser.data(parser, "$#{byte_size(rdb_data)}\r\n" <> rdb_data)

      # Two SET commands
      cmds =
        "*3\r\n$3\r\nSET\r\n$4\r\nkey1\r\n$6\r\nvalue1\r\n" <>
          "*3\r\n$3\r\nSET\r\n$4\r\nkey2\r\n$6\r\nvalue2\r\n"

      {:ok, commands, _parser, _flags} = Vdr.RedisStream.Parser.data(parser, cmds)

      assert length(commands) == 2

      assert match?(
               [{0, {:set, "key1", _}, _, _}, {0, {:set, "key2", _}, _, _}],
               commands
             )
    end

    test "parses RPUSH command in streaming mode" do
      parser = Vdr.RedisStream.Parser.create()

      # Feed minimal RDB first
      rdb_data = build_minimal_rdb()

      {:ok, _, parser, _flags} =
        Vdr.RedisStream.Parser.data(parser, "$#{byte_size(rdb_data)}\r\n" <> rdb_data)

      # RPUSH with 2 values: *4\r\n$6\r\nRPUSH\r\n$7\r\nmylist\r\n$5\r\nitem1\r\n$5\r\nitem2\r\n
      cmd = "*4\r\n$5\r\nRPUSH\r\n$6\r\nmylist\r\n$5\r\nitem1\r\n$5\r\nitem2\r\n"

      {:ok, commands, _parser, _flags} = Vdr.RedisStream.Parser.data(parser, cmd)

      assert length(commands) == 1

      assert match?(
               [{0, {:rpush, "mylist", ["item1", "item2"]}, _, _}],
               commands
             )
    end
  end

  describe "RDB transfer integration" do
    test "preserves command origin, selected database and offset at every packet split" do
      # repl-stream-db is ignored: the primary sends SELECT after a full resync.
      aux = <<250>> <> encode_string("repl-stream-db") <> encode_string("7")
      <<"REDIS0012", body::binary>> = build_rdb_with_data()
      rdb = "REDIS0012" <> aux <> body
      select = resp(["SELECT", "4"])
      set = "*3\r\n$3\r\nsEt\r\n$1\r\nk\r\n$3\r\n" <> <<255, 13, 10>> <> "\r\n"
      live = select <> set
      all = "$#{byte_size(rdb)}\r\n" <> rdb <> live
      frame_ends = [0, byte_size(select), byte_size(live)]

      for split <- 0..byte_size(all) do
        <<first::binary-size(split), last::binary>> = all
        parser = Vdr.RedisStream.Parser.create()

        batches =
          for chunk <- [first, last] do
            {:ok, commands, ^parser, flags} = Vdr.RedisStream.Parser.data(parser, chunk)
            {snapshot, stream} = Enum.split(commands, flags.snapshot_commands)
            {snapshot, stream, flags}
          end

        assert [{0, {:set, "test", "data"}, _, _}] = Enum.flat_map(batches, &elem(&1, 0))
        assert [{4, {:set, "k", <<255, 13, 10>>}, _, _}] = Enum.flat_map(batches, &elem(&1, 1))
        assert Enum.count(batches, fn {_, _, f} -> f.streaming_started end) == 1

        # Only complete frames count towards the offset.
        live_received = max(0, split - (byte_size(all) - byte_size(live)))
        complete = frame_ends |> Enum.filter(&(&1 <= live_received)) |> Enum.max()

        assert [complete, byte_size(live) - complete] ==
                 Enum.map(batches, &elem(&1, 2).stream_bytes)
      end
    end

    test "rejects a snapshot whose declared end does not match EOF and checksum" do
      for rdb <- ["REDIS0012" <> <<255, 0>>, build_minimal_rdb() <> <<0>>] do
        parser = Vdr.RedisStream.Parser.create()
        assert {:error, _} = Vdr.RedisStream.Parser.data(parser, "$#{byte_size(rdb)}\r\n" <> rdb)
      end
    end

    test "raises on commands that CommandParser cannot interpret" do
      parser = Vdr.RedisStream.Parser.create(rdb: false)

      assert_raise ArgumentError, fn ->
        Vdr.RedisStream.Parser.data(parser, resp(["INCRBY", "counter", "NaN"]))
      end
    end

    test "checks a nonzero CRC even when its trailer is split" do
      parser = Vdr.RedisStream.Parser.create()

      assert {:ok, [], ^parser, _} =
               Vdr.RedisStream.Parser.data(parser, "$18\r\nREDIS0012" <> <<255, 1, 0, 0, 0>>)

      assert {:error, "invalid_rdb_checksum"} =
               Vdr.RedisStream.Parser.data(parser, <<0, 0, 0, 0>>)
    end

    test "decodes ordinary collections and mixed plain and packed quicklist nodes" do
      # Packed entry 0xdfff is the signed 13-bit integer -1.
      packed = <<10::little-32, 1::little-16, 0xDF, 0xFF, 2, 0xFF>>

      objects = [
        <<1>>,
        encode_string("list"),
        <<2>>,
        encode_string("one"),
        encode_string("two"),
        <<2>>,
        encode_string("set"),
        <<1>>,
        encode_string("member"),
        <<18>>,
        encode_string("quick"),
        <<2, 1>>,
        encode_string("plain"),
        <<2>>,
        encode_string(packed)
      ]

      rdb = IO.iodata_to_binary(["REDIS0012", objects, <<255, 0::64>>])
      parser = Vdr.RedisStream.Parser.create()

      {:ok, commands, ^parser, _} =
        Vdr.RedisStream.Parser.data(parser, "$#{byte_size(rdb)}\r\n" <> rdb)

      assert Enum.map(commands, &elem(&1, 2)) == [
               ["RPUSH", "list", "one", "two"],
               ["SADD", "set", "member"],
               ["RPUSH", "quick", "plain", "-1"]
             ]
    end

    test "treats REPLCONF GETACK as an ACK request regardless of its arguments" do
      for frame <- [
            ["REPLCONF", "GETACK", "*"],
            ["replconf", "getack"],
            ["REPLCONF", "GETACK", "*", "extra"]
          ] do
        parser = Vdr.RedisStream.Parser.create(rdb: false)

        assert {:ok, [], ^parser, %{replconf_getack: true}} =
                 Vdr.RedisStream.Parser.data(parser, resp(frame))
      end
    end

    test "rejects malformed RESP terminators and invalid database selections" do
      for frame <- ["*1\r\n$4\r\nPINGxx", "*2\r\n$6\r\nSELECT\r\n$1\r\nx\r\n"] do
        parser = Vdr.RedisStream.Parser.create(rdb: false)
        assert {:error, _} = Vdr.RedisStream.Parser.data(parser, frame)
      end
    end

    test "parses RDB bulk string header and transitions to reading state" do
      parser = Vdr.RedisStream.Parser.create()

      # Simulate PSYNC response followed by RDB bulk string header
      # $88\r\n (88 bytes of RDB data to follow)
      # This is followed by actual RDB data (we'll use a simple valid RDB)

      # Simple RDB file: REDIS version + EOF + checksum
      # Create minimal valid RDB
      rdb_data = build_minimal_rdb()
      rdb_header = "$#{byte_size(rdb_data)}\r\n"

      # Feed header
      {:ok, commands1, parser, _flags} = Vdr.RedisStream.Parser.data(parser, rdb_header)
      # Should return empty - just parsed header
      assert commands1 == []

      # Feed RDB data in chunks
      chunk_size = 30
      chunks = for <<chunk::binary-size(chunk_size) <- rdb_data>>, do: chunk
      # Get remaining bytes if any
      remainder_size = rem(byte_size(rdb_data), chunk_size)

      chunks =
        if remainder_size > 0 do
          chunks ++ [binary_part(rdb_data, byte_size(rdb_data) - remainder_size, remainder_size)]
        else
          chunks
        end

      {final_parser, all_commands} =
        Enum.reduce(chunks, {parser, []}, fn chunk, {p, cmds} ->
          {:ok, new_cmds, new_parser, _flags} = Vdr.RedisStream.Parser.data(p, chunk)
          {new_parser, cmds ++ new_cmds}
        end)

      # Should have transitioned to streaming mode after RDB
      assert is_reference(final_parser)

      # all_commands should contain any commands from the RDB (empty in minimal RDB)
      assert is_list(all_commands)
    end

    test "parses RDB with data and then command stream" do
      parser = Vdr.RedisStream.Parser.create()

      # Build an RDB file with actual data
      rdb_data = build_rdb_with_data()
      rdb_header = "$#{byte_size(rdb_data)}\r\n"

      # Feed RDB
      {:ok, commands1, parser, _flags} =
        Vdr.RedisStream.Parser.data(parser, rdb_header <> rdb_data)

      # Should have parsed commands from RDB
      assert length(commands1) > 0

      # Verify we got SET commands from RDB
      set_commands =
        Enum.filter(commands1, fn
          {_db, {:set, _, _}, _raw, _affected_keys} -> true
          _ -> false
        end)

      assert length(set_commands) > 0

      # Now feed streaming commands
      # *3\r\n$3\r\nSET\r\n$4\r\nkey1\r\n$6\r\nvalue1\r\n
      resp_cmd = "*3\r\n$3\r\nSET\r\n$4\r\nkey1\r\n$6\r\nvalue1\r\n"
      {:ok, commands2, parser, _flags} = Vdr.RedisStream.Parser.data(parser, resp_cmd)

      # Should have parsed the SET command from stream
      assert length(commands2) == 1
      assert match?([{0, {:set, "key1", "value1"}, _, _}], commands2)

      assert is_reference(parser)
    end

    test "handles leading newlines before RDB header" do
      parser = Vdr.RedisStream.Parser.create()

      # Redis sends \n while preparing RDB
      rdb = build_minimal_rdb()
      data = "\n\n\n$#{byte_size(rdb)}\r\n" <> rdb

      {:ok, _commands, parser, _flags} = Vdr.RedisStream.Parser.data(parser, data)
      assert is_reference(parser)
    end

    test "parses multiple commands in streaming mode" do
      parser = Vdr.RedisStream.Parser.create()

      # Feed RDB first
      rdb_data = build_minimal_rdb()
      rdb_header = "$#{byte_size(rdb_data)}\r\n"

      {:ok, _commands, parser, _flags} =
        Vdr.RedisStream.Parser.data(parser, rdb_header <> rdb_data)

      # Feed multiple RESP commands at once
      commands_data =
        "*3\r\n$3\r\nSET\r\n$4\r\nkey1\r\n$6\r\nvalue1\r\n" <>
          "*3\r\n$3\r\nSET\r\n$4\r\nkey2\r\n$6\r\nvalue2\r\n" <>
          "*4\r\n$5\r\nRPUSH\r\n$6\r\nmylist\r\n$5\r\nitem1\r\n$5\r\nitem2\r\n"

      {:ok, commands, parser, _flags} = Vdr.RedisStream.Parser.data(parser, commands_data)

      # Should have parsed 3 commands
      assert length(commands) == 3

      # Verify command types
      assert match?({0, {:set, "key1", "value1"}, _, _}, Enum.at(commands, 0))
      assert match?({0, {:set, "key2", "value2"}, _, _}, Enum.at(commands, 1))

      assert match?(
               {0, {:rpush, "mylist", ["item1", "item2"]}, _, _},
               Enum.at(commands, 2)
             )

      assert is_reference(parser)
    end

    test "filters out SELECT commands and tracks database changes" do
      parser = Vdr.RedisStream.Parser.create()

      # Feed RDB first
      rdb_data = build_minimal_rdb()

      {:ok, _commands, parser, _flags} =
        Vdr.RedisStream.Parser.data(parser, "$#{byte_size(rdb_data)}\r\n" <> rdb_data)

      # SELECT command should be filtered out but db should change
      select_cmd = "*2\r\n$6\r\nSELECT\r\n$1\r\n3\r\n"
      set_cmd = "*3\r\n$3\r\nSET\r\n$4\r\nkey1\r\n$6\r\nvalue1\r\n"

      {:ok, commands, parser, _flags} = Vdr.RedisStream.Parser.data(parser, select_cmd <> set_cmd)

      # Should only have SET command, SELECT filtered out
      assert length(commands) == 1
      assert match?([{3, {:set, "key1", "value1"}, _, _}], commands)

      assert is_reference(parser)
    end

    test "filters out PING and REPLCONF commands and returns flags" do
      parser = Vdr.RedisStream.Parser.create()

      # Feed RDB first
      rdb_data = build_minimal_rdb()

      {:ok, _commands, parser, _flags} =
        Vdr.RedisStream.Parser.data(parser, "$#{byte_size(rdb_data)}\r\n" <> rdb_data)

      # PING and REPLCONF should be filtered but signaled via flags
      ping_cmd = "*1\r\n$4\r\nPING\r\n"
      replconf_cmd = "*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n"
      set_cmd = "*3\r\n$3\r\nSET\r\n$4\r\nkey1\r\n$6\r\nvalue1\r\n"

      {:ok, commands, parser, flags} =
        Vdr.RedisStream.Parser.data(parser, ping_cmd <> replconf_cmd <> set_cmd)

      # Should only have SET command
      assert length(commands) == 1
      assert match?([{0, {:set, _, _}, _, _}], commands)

      # Flags should indicate PING and REPLCONF GETACK were received
      assert flags.ping == true
      assert flags.replconf_getack == true

      assert is_reference(parser)
    end

    test "handles chunked data correctly" do
      parser = Vdr.RedisStream.Parser.create()

      # Build full data
      rdb_data = build_minimal_rdb()

      full_data =
        "$#{byte_size(rdb_data)}\r\n" <>
          rdb_data <>
          "*3\r\n$3\r\nSET\r\n$4\r\nkey1\r\n$6\r\nvalue1\r\n"

      # Feed in tiny chunks
      chunk_size = 5

      {_final_parser, all_commands} =
        Enum.reduce(0..div(byte_size(full_data), chunk_size), {parser, []}, fn i, {p, cmds} ->
          offset = i * chunk_size
          remaining = byte_size(full_data) - offset
          size = min(chunk_size, remaining)

          if size > 0 do
            chunk = binary_part(full_data, offset, size)

            {:ok, new_cmds, new_parser, _flags} = Vdr.RedisStream.Parser.data(p, chunk)
            {new_parser, cmds ++ new_cmds}
          else
            {p, cmds}
          end
        end)

      # Should still parse correctly
      set_commands =
        Enum.filter(all_commands, fn
          {_db, {:set, _, _}, _raw, _affected_keys} -> true
          _ -> false
        end)

      assert length(set_commands) >= 1
    end
  end

  defmodule RecordingCallback do
    @behaviour Vdr.RedisStream.Callback
    def init(_), do: {:ok, []}
    def handle_replication_start(_), do: {:ok, [:snapshot]}
    def handle_streaming_start(events), do: {:ok, [:streaming | events]}

    def handle_commands(events, commands) do
      {:ok, Enum.reduce(commands, events, fn cmd, acc -> [{cmd.db, cmd.command} | acc] end)}
    end

    def handle_call(events, :events), do: {:reply, Enum.reverse(events), events}
    def handle_info(events, _), do: {:noreply, events}
    def handle_destroy(_), do: :ok
  end

  test "replica orders snapshot callbacks and resumes from the first unapplied byte" do
    alias Vdr.RedisStream.Replica
    {:ok, listener} = :gen_tcp.listen(0, [:binary, active: false, ip: {127, 0, 0, 1}])
    {:ok, port} = :inet.port(listener)

    replica =
      start_supervised!(
        {Replica,
         host: "127.0.0.1",
         port: port,
         callback_module: RecordingCallback,
         reconnect_delay_ms: 10,
         ack_interval_ms: 60_000}
      )

    socket = accept_psync(listener, "?", -1)
    rdb = build_rdb_with_data()
    select = resp(["SELECT", "3"])
    write = resp(["SET", "k", "v"])
    ack = resp(["REPLCONF", "GETACK", "*"])
    initial = 100
    applied = initial + byte_size(select <> write <> ack)
    id = String.duplicate("a", 40)

    :ok =
      :gen_tcp.send(socket, [
        "+FULLRESYNC #{id} #{initial}\r\n$#{byte_size(rdb)}\r\n",
        rdb,
        select,
        write,
        ack,
        "*3\r\n$"
      ])

    expect_frame(socket, ["REPLCONF", "ACK", Integer.to_string(applied)])

    assert Replica.call(replica, :events) == [
             :snapshot,
             {0, {:set, "test", "data"}},
             :streaming,
             {3, {:set, "k", "v"}}
           ]

    :ok = :gen_tcp.close(socket)
    resumed = accept_psync(listener, id, applied + 1)
    next_id = String.duplicate("b", 40)
    :ok = :gen_tcp.send(resumed, ["+CONTINUE #{next_id}\r\n", write, ack])

    expect_frame(resumed, [
      "REPLCONF",
      "ACK",
      Integer.to_string(applied + byte_size(write <> ack))
    ])

    assert Enum.count(Replica.call(replica, :events), &(&1 == {3, {:set, "k", "v"}})) == 2
    :ok = :gen_tcp.close(resumed)
    third = accept_psync(listener, next_id, applied + byte_size(write <> ack) + 1)
    :ok = :gen_tcp.send(third, "+FULLRESYNC #{id} 200\r\n$18\r\nREDIS")
    :ok = :gen_tcp.close(third)
    accept_psync(listener, "?", -1)
  end

  defmodule FailingStreamingStartCallback do
    @behaviour Vdr.RedisStream.Callback
    def init(_), do: {:ok, nil}
    def handle_replication_start(state), do: {:ok, state}
    def handle_streaming_start(_), do: {:error, :boom}
    def handle_commands(state, _commands), do: {:ok, state}
    def handle_call(state, _), do: {:reply, :ok, state}
    def handle_info(state, _), do: {:noreply, state}
    def handle_destroy(_), do: :ok
  end

  test "pending stream writes advance the offset only after commit" do
    alias Vdr.RedisStream.Replica
    {:ok, listener} = :gen_tcp.listen(0, [:binary, active: false, ip: {127, 0, 0, 1}])
    {:ok, port} = :inet.port(listener)
    instance = make_ref()

    {:ok, replica} =
      Veidrodelis.start_link(
        id: instance,
        commit_interval: 30_000,
        reconnect_delay_ms: 10,
        backend: {:redis, [host: "127.0.0.1", port: port, ack_interval_ms: 60_000]}
      )

    socket = accept_psync(listener, "?", -1)
    id = String.duplicate("d", 40)
    rdb = build_minimal_rdb()
    ack = resp(["REPLCONF", "GETACK", "*"])
    write = resp(~w(INCR n))
    :ok = :gen_tcp.send(socket, ["+FULLRESYNC #{id} 0\r\n$#{byte_size(rdb)}\r\n", rdb, write])
    wait_for_pending(replica, 100)
    assert 0 = Replica.get_offset(replica)
    assert {:ok, nil} = Veidrodelis.get(instance, 0, "n")

    ref = make_ref()
    :ok = Veidrodelis.watch(instance, 0, "n", ref)
    assert {:ok, "1"} = Veidrodelis.get(instance, 0, "n")
    refute_received {^ref, %Vdr.WatchEvent.Update{}}
    :ok = :gen_tcp.send(socket, [write, ack])
    offset = byte_size(write) * 2 + byte_size(ack)
    expect_frame(socket, ["REPLCONF", "ACK", "#{offset}"])
    assert_receive {^ref, %Vdr.WatchEvent.Update{}}
    assert {:ok, "2"} = Veidrodelis.get(instance, 0, "n")
    :ok = :gen_tcp.send(socket, write)
    wait_for_pending(replica, 100)
    :ok = :gen_tcp.close(socket)
    accept_psync(listener, id, offset + byte_size(write) + 1)
    assert {:ok, "3"} = Veidrodelis.get(instance, 0, "n")
  end

  defp wait_for_pending(_, 0), do: flunk("expected a staged write")

  defp wait_for_pending(pid, attempts) do
    if Vdr.RedisStream.Replica.get_callback_state(pid).pending == [] do
      Process.sleep(5)
      wait_for_pending(pid, attempts - 1)
    end
  end

  test "a transaction stays invisible across TCP chunks and PSYNC CONTINUE" do
    {:ok, listener} = :gen_tcp.listen(0, [:binary, active: false, ip: {127, 0, 0, 1}])
    {:ok, port} = :inet.port(listener)
    instance = make_ref()

    {:ok, _} =
      Veidrodelis.start_link(
        id: instance,
        reconnect_delay_ms: 10,
        backend: {:redis, [host: "127.0.0.1", port: port, ack_interval_ms: 60_000]}
      )

    socket = accept_psync(listener, "?", -1)
    rdb = build_minimal_rdb()
    repl_id = String.duplicate("c", 40)
    ack = resp(["REPLCONF", "GETACK", "*"])
    first = resp(["MULTI"]) <> resp(~w(SET before one)) <> resp(~w(SELECT 1)) <> ack

    :ok =
      :gen_tcp.send(socket, ["+FULLRESYNC #{repl_id} 0\r\n$#{byte_size(rdb)}\r\n", rdb, first])

    expect_frame(socket, ["REPLCONF", "ACK", "#{byte_size(first)}"])
    assert {:ok, nil} = Veidrodelis.get(instance, 0, "before")

    :ok = :gen_tcp.close(socket)
    resumed = accept_psync(listener, repl_id, byte_size(first) + 1)
    last = resp(~w(SET after two)) <> resp(["EXEC"]) <> ack
    :ok = :gen_tcp.send(resumed, ["+CONTINUE\r\n", last])
    expect_frame(resumed, ["REPLCONF", "ACK", "#{byte_size(first) + byte_size(last)}"])
    assert {:ok, "one"} = Veidrodelis.get(instance, 0, "before")
    assert {:ok, "two"} = Veidrodelis.get(instance, 1, "after")
  end

  test "replica stops with handle_streaming_start_failed when the callback fails" do
    Process.flag(:trap_exit, true)
    {:ok, listener} = :gen_tcp.listen(0, [:binary, active: false, ip: {127, 0, 0, 1}])
    {:ok, port} = :inet.port(listener)

    {:ok, replica} =
      Vdr.RedisStream.Replica.start_link(
        host: "127.0.0.1",
        port: port,
        callback_module: FailingStreamingStartCallback,
        reconnect: false
      )

    socket = accept_psync(listener, "?", -1)
    rdb = build_minimal_rdb()
    id = String.duplicate("a", 40)
    :ok = :gen_tcp.send(socket, ["+FULLRESYNC #{id} 0\r\n$#{byte_size(rdb)}\r\n", rdb])

    assert_receive {:EXIT, ^replica, {:handle_streaming_start_failed, :boom}}, 3000
  end

  defp accept_psync(listener, id, offset) do
    {:ok, socket} = :gen_tcp.accept(listener, 3000)

    for {frame, reply} <- [
          {["PING"], "+PONG"},
          {["REPLCONF", "listening-port", "99999"], "+OK"},
          {["REPLCONF", "capa", "psync2"], "+OK"}
        ] do
      expect_frame(socket, frame)
      :ok = :gen_tcp.send(socket, reply <> "\r\n")
    end

    expect_frame(socket, ["PSYNC", id, Integer.to_string(offset)])
    socket
  end

  defp expect_frame(socket, args) do
    expected = resp(args)
    assert {:ok, ^expected} = :gen_tcp.recv(socket, byte_size(expected), 3000)
  end

  defp resp(args) do
    "*#{length(args)}\r\n" <>
      Enum.map_join(args, fn arg -> "$#{byte_size(arg)}\r\n#{arg}\r\n" end)
  end

  defp build_minimal_rdb() do
    # REDIS0012 (magic + version 12) + EOF (255) + 8 byte checksum
    "REDIS0012" <> <<255>> <> <<0, 0, 0, 0, 0, 0, 0, 0>>
  end

  defp build_rdb_with_data() do
    # Build a simple RDB with one SET command
    # REDIS magic + version
    magic = "REDIS0012"

    # SELECTDB opcode (254) + db number (0)
    selectdb = <<254, 0>>

    # String value: key="test", value="data"
    # Type=0 (string), key (length=4, data="test"), value (length=4, data="data")
    key_data = encode_string("test")
    value_data = encode_string("data")
    kv_pair = <<0>> <> key_data <> value_data

    # EOF + checksum
    eof_and_checksum = <<255, 0, 0, 0, 0, 0, 0, 0, 0>>

    magic <> selectdb <> kv_pair <> eof_and_checksum
  end

  defp encode_string(str) when is_binary(str) do
    len = byte_size(str)
    # Simple length encoding for strings < 64 bytes
    <<len>> <> str
  end
end
