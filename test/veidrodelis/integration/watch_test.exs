defmodule Veidrodelis.Integration.WatchTest do
  @moduledoc """
  Integration tests for watch functionality.

  Tests real-time key update notifications through replication.
  """

  use ExUnit.Case, async: false
  use CommandMatchers
  use IntegrationHelpers
  require Logger

  setup do
    setup_redis()
  end

  describe "watch notifications" do
    @describetag timeout: 30_000

    setup %{redis: redis} do
      setup_veidrodelis(redis)
    end

    test "receives Update notification for SET command", %{redis: redis} do
      ref = make_ref()

      # Subscribe to key
      :ok = Veidrodelis.watch(vdr_id(), 0, "test:key", ref)

      # Update key in Redis
      Redix.command!(redis, ["SET", "test:key", "value1"])

      # Expect notification
      assert_receive {^ref, %Vdr.WatchEvent.Update{command: cmd, db: 0}}, 2000
      assert {:set, "test:key", "value1"} = cmd
    end

    test "receives Update notification for DEL command", %{redis: redis} do
      ref = make_ref()

      # Set initial value
      Redix.command!(redis, ["SET", "test:del", "initial"])

      # Wait for replication
      assert_within 1000 do
        assert {:ok, "initial"} == Veidrodelis.get(vdr_id(), 0, "test:del")
      end

      # Subscribe to key
      :ok = Veidrodelis.watch(vdr_id(), 0, "test:del", ref)

      # Delete key in Redis
      Redix.command!(redis, ["DEL", "test:del"])

      # Expect notification
      assert_receive {^ref, %Vdr.WatchEvent.Update{command: cmd, db: 0}}, 2000
      assert {:del, ["test:del"]} = cmd
    end

    test "receives Update notification for LPUSH command", %{redis: redis} do
      ref = make_ref()

      # Subscribe to key
      :ok = Veidrodelis.watch(vdr_id(), 0, "test:list", ref)

      # Push to list in Redis
      Redix.command!(redis, ["LPUSH", "test:list", "item1"])

      # Expect notification
      assert_receive {^ref, %Vdr.WatchEvent.Update{command: cmd, db: 0}}, 2000
      assert {:lpush, "test:list", ["item1"]} = cmd
    end

    test "receives Update notification for HSET command", %{redis: redis} do
      ref = make_ref()

      # Subscribe to key
      :ok = Veidrodelis.watch(vdr_id(), 0, "test:hash", ref)

      # Set hash field in Redis
      Redix.command!(redis, ["HSET", "test:hash", "field1", "value1"])

      # Expect notification
      assert_receive {^ref, %Vdr.WatchEvent.Update{command: cmd, db: 0}}, 2000
      assert {:hmset, "test:hash", [{"field1", "value1"}]} = cmd
    end

    test "receives Update notification for SADD command", %{redis: redis} do
      ref = make_ref()

      # Subscribe to key
      :ok = Veidrodelis.watch(vdr_id(), 0, "test:set", ref)

      # Add to set in Redis
      Redix.command!(redis, ["SADD", "test:set", "member1"])

      # Expect notification
      assert_receive {^ref, %Vdr.WatchEvent.Update{command: cmd, db: 0}}, 2000
      assert {:sadd, "test:set", ["member1"]} = cmd
    end

    test "receives Update notification for ZADD command", %{redis: redis} do
      ref = make_ref()

      # Subscribe to key
      :ok = Veidrodelis.watch(vdr_id(), 0, "test:zset", ref)

      # Add to sorted set in Redis
      Redix.command!(redis, ["ZADD", "test:zset", "1.0", "member1"])

      # Expect notification
      assert_receive {^ref, %Vdr.WatchEvent.Update{command: cmd, db: 0}}, 2000
      assert {:zadd, "test:zset", [{1.0, "member1"}], []} = cmd
    end

    test "does not receive notification for unwatched key", %{redis: redis} do
      ref = make_ref()

      # Subscribe to one key
      :ok = Veidrodelis.watch(vdr_id(), 0, "watched:key", ref)

      # Update a different key
      Redix.command!(redis, ["SET", "other:key", "value"])

      # Should not receive notification
      refute_receive {^ref, _}, 1000
    end

    test "receives notifications for multiple watched keys", %{redis: redis} do
      ref1 = make_ref()
      ref2 = make_ref()

      # Subscribe to two keys with different refs
      :ok = Veidrodelis.watch(vdr_id(), 0, "key1", ref1)
      :ok = Veidrodelis.watch(vdr_id(), 0, "key2", ref2)

      # Update both keys
      Redix.command!(redis, ["SET", "key1", "value1"])
      Redix.command!(redis, ["SET", "key2", "value2"])

      # Expect both notifications
      assert_receive {^ref1, %Vdr.WatchEvent.Update{command: {:set, "key1", _}}}, 2000
      assert_receive {^ref2, %Vdr.WatchEvent.Update{command: {:set, "key2", _}}}, 2000
    end

    test "multiple watchers receive notification for same key", %{redis: redis} do
      ref1 = make_ref()

      # Watch same key from two different processes
      parent = self()

      pid2 =
        spawn(fn ->
          ref2 = make_ref()
          :ok = Veidrodelis.watch(vdr_id(), 0, "shared:key", ref2)
          send(parent, {:ready, ref2})

          receive do
            {^ref2, %Vdr.WatchEvent.Update{}} ->
              send(parent, :watcher2_received)
          after
            3000 -> :timeout
          end
        end)

      # Wait for second watcher to be ready
      assert_receive {:ready, _ref2}, 1000

      # Watch from first process
      :ok = Veidrodelis.watch(vdr_id(), 0, "shared:key", ref1)

      # Update key
      Redix.command!(redis, ["SET", "shared:key", "value"])

      # Both should receive notification
      assert_receive {^ref1, %Vdr.WatchEvent.Update{}}, 2000
      assert_receive :watcher2_received, 2000

      # Cleanup
      Process.exit(pid2, :normal)
    end

    test "unwatch stops notifications", %{redis: redis} do
      ref = make_ref()

      # Subscribe and then unsubscribe
      :ok = Veidrodelis.watch(vdr_id(), 0, "temp:key", ref)
      :ok = Veidrodelis.unwatch(vdr_id(), 0, "temp:key")

      # Update key
      Redix.command!(redis, ["SET", "temp:key", "value"])

      # Should not receive notification
      refute_receive {^ref, _}, 1000
    end

    test "unwatch drops pending events for the watch and keeps other events", %{redis: redis} do
      ref = make_ref()
      other_ref = make_ref()
      :ok = Veidrodelis.watch(vdr_id(), 0, "pending:key", ref)
      :ok = Veidrodelis.watch(vdr_id(), 0, "pending:other", other_ref)

      Redix.command!(redis, ["SET", "pending:key", "value1"])
      Redix.command!(redis, ["SET", "pending:key", "value2"])
      Redix.command!(redis, ["SET", "pending:other", "value"])
      wait_for_pending_events(ref, 2)
      wait_for_pending_events(other_ref, 1)

      :ok = Veidrodelis.unwatch(vdr_id(), 0, "pending:key")

      refute_received {^ref, _}
      assert_received {^other_ref, %Vdr.WatchEvent.Update{command: {:set, "pending:other", _}}}
    end

    test "unwatch keeps pending events when another watch uses the same ref", %{redis: redis} do
      ref = make_ref()
      :ok = Veidrodelis.watch(vdr_id(), 0, "shared_ref:key", ref)
      :ok = Veidrodelis.watch_prefix(vdr_id(), 0, "shared_ref:prefix:", ref)

      Redix.command!(redis, ["SET", "shared_ref:key", "value"])
      wait_for_pending_events(ref, 1)

      :ok = Veidrodelis.unwatch(vdr_id(), 0, "shared_ref:key")

      assert_received {^ref, %Vdr.WatchEvent.Update{command: {:set, "shared_ref:key", _}}}

      Redix.command!(redis, ["SET", "shared_ref:prefix:1", "value"])

      assert_receive {^ref, %Vdr.WatchEvent.Update{command: {:set, "shared_ref:prefix:1", _}}},
                     2000
    end

    test "watches are per-database scoped", %{redis: redis} do
      ref_db0 = make_ref()
      ref_db1 = make_ref()

      # Watch same key in different databases
      :ok = Veidrodelis.watch(vdr_id(), 0, "db:key", ref_db0)
      :ok = Veidrodelis.watch(vdr_id(), 1, "db:key", ref_db1)

      # Update in DB 0
      Redix.command!(redis, ["SET", "db:key", "value0"])

      # Only DB 0 watcher should receive notification
      assert_receive {^ref_db0, %Vdr.WatchEvent.Update{db: 0}}, 2000
      refute_receive {^ref_db1, _}, 500

      # Update in DB 1
      Redix.command!(redis, ["SELECT", "1"])
      Redix.command!(redis, ["SET", "db:key", "value1"])
      Redix.command!(redis, ["SELECT", "0"])

      # Only DB 1 watcher should receive notification
      assert_receive {^ref_db1, %Vdr.WatchEvent.Update{db: 1}}, 2000
    end

    test "receives Init message when streaming starts", %{redis: _redis} do
      # This test verifies that watchers registered during RDB transfer
      # receive Init messages when streaming starts
      ref = make_ref()

      # Start new instance
      {:ok, vdr2} =
        Veidrodelis.start_link(
          id: :watch_init_test,
          backend: {:redis, [host: redis_host(), port: redis_port()]}
        )

      # Wait for replication to actually start (reach :replication internal state)
      # This is when the replica accepts callback calls
      # External states that indicate :replication are :rdb_transfer and :streaming
      assert_within 2000 do
        state = Veidrodelis.Redis.get_replication_state(vdr2)
        assert state in [:rdb_transfer, :streaming]
      end

      # Get current state to determine if Init was already sent
      current_state = Veidrodelis.Redis.get_replication_state(vdr2)

      # Subscribe to key
      :ok = Veidrodelis.watch(:watch_init_test, 0, "init:key", ref)

      # If we were already streaming when we subscribed, we should have
      # received Init during handle_streaming_start callback execution.
      # If we subscribed during RDB/PSYNC, we'll receive Init when streaming starts.
      # Either way, an Init message should be sent.

      # Note: Due to timing, if streaming already started before our watch call,
      # the Init message was already sent to an empty watcher list, so we won't
      # receive it. This is expected behavior. The Init message is sent to watchers
      # that exist when handle_streaming_start is called.

      # To make this test reliable, we just skip it if we're already streaming
      case current_state do
        :streaming ->
          # Already streaming - Init was sent before we watched, so this test
          # doesn't apply. We'll just verify we can watch successfully.
          :ok

        _ ->
          # Not yet streaming - we should receive Init when it does
          assert_receive {^ref, %Vdr.WatchEvent.Init{}}, 5000
      end

      # Cleanup
      Veidrodelis.stop(vdr2)
    end
  end

  describe "prefix watch notifications" do
    @describetag timeout: 30_000

    setup %{redis: redis} do
      setup_veidrodelis(redis)
    end

    test "receives Update notification for matching prefix", %{redis: redis} do
      ref = make_ref()

      :ok = Veidrodelis.watch_prefix(vdr_id(), 0, "prefix:user:", ref)

      Redix.command!(redis, ["SET", "prefix:user:123", "value1"])

      assert_receive {^ref, %Vdr.WatchEvent.Update{command: cmd, db: 0}}, 2000
      assert {:set, "prefix:user:123", "value1"} = cmd
    end

    test "does not receive notification for non-matching prefix", %{redis: redis} do
      ref = make_ref()

      :ok = Veidrodelis.watch_prefix(vdr_id(), 0, "prefix:watched:", ref)

      Redix.command!(redis, ["SET", "prefix:other:123", "value"])

      refute_receive {^ref, _}, 1000
    end

    test "prefix watches are per-database scoped", %{redis: redis} do
      ref_db0 = make_ref()
      ref_db1 = make_ref()

      :ok = Veidrodelis.watch_prefix(vdr_id(), 0, "prefix:db:", ref_db0)
      :ok = Veidrodelis.watch_prefix(vdr_id(), 1, "prefix:db:", ref_db1)

      Redix.command!(redis, ["SET", "prefix:db:key", "value0"])

      assert_receive {^ref_db0, %Vdr.WatchEvent.Update{db: 0}}, 2000
      refute_receive {^ref_db1, _}, 500

      Redix.command!(redis, ["SELECT", "1"])
      Redix.command!(redis, ["SET", "prefix:db:key", "value1"])
      Redix.command!(redis, ["SELECT", "0"])

      assert_receive {^ref_db1, %Vdr.WatchEvent.Update{db: 1}}, 2000
    end

    test "overlapping prefixes both receive notifications", %{redis: redis} do
      ref_parent = make_ref()
      ref_child = make_ref()

      :ok = Veidrodelis.watch_prefix(vdr_id(), 0, "prefix:overlap:", ref_parent)
      :ok = Veidrodelis.watch_prefix(vdr_id(), 0, "prefix:overlap:child:", ref_child)

      Redix.command!(redis, ["SET", "prefix:overlap:child:key", "value"])

      assert_receive {^ref_parent, %Vdr.WatchEvent.Update{command: {:set, _, _}}}, 2000
      assert_receive {^ref_child, %Vdr.WatchEvent.Update{command: {:set, _, _}}}, 2000
    end

    test "unwatch_prefix stops notifications", %{redis: redis} do
      ref = make_ref()

      :ok = Veidrodelis.watch_prefix(vdr_id(), 0, "prefix:temp:", ref)
      :ok = Veidrodelis.unwatch_prefix(vdr_id(), 0, "prefix:temp:")

      Redix.command!(redis, ["SET", "prefix:temp:key", "value"])

      refute_receive {^ref, _}, 1000
    end

    test "unwatch_prefix drops pending events for the watch", %{redis: redis} do
      ref = make_ref()
      :ok = Veidrodelis.watch_prefix(vdr_id(), 0, "prefix:pending:", ref)

      Redix.command!(redis, ["SET", "prefix:pending:1", "value"])
      Redix.command!(redis, ["SET", "prefix:pending:2", "value"])
      wait_for_pending_events(ref, 2)

      :ok = Veidrodelis.unwatch_prefix(vdr_id(), 0, "prefix:pending:")

      refute_received {^ref, _}
    end

    test "returns error when trying to watch same prefix twice from same process" do
      ref = make_ref()

      :ok = Veidrodelis.watch_prefix(vdr_id(), 0, "prefix:dup:", ref)
      {:error, :already_registered} = Veidrodelis.watch_prefix(vdr_id(), 0, "prefix:dup:", ref)
    end

    test "unwatch_prefix returns error for non-existent prefix watch" do
      {:error, :not_found} = Veidrodelis.unwatch_prefix(vdr_id(), 0, "prefix:missing:")
    end

    test "prefix watches are cleaned up when watcher process exits", %{redis: redis} do
      parent = self()
      ref = make_ref()

      pid =
        spawn(fn ->
          :ok = Veidrodelis.watch_prefix(vdr_id(), 0, "prefix:cleanup:", ref)
          send(parent, :ready)
        end)

      assert_receive :ready, 1000
      Process.sleep(100)
      refute Process.alive?(pid)

      Redix.command!(redis, ["SET", "prefix:cleanup:key", "value"])

      refute_receive {^ref, _}, 1000
    end

    test "receives notifications for matching keys in MSET", %{redis: redis} do
      ref = make_ref()

      :ok = Veidrodelis.watch_prefix(vdr_id(), 0, "prefix:mset:", ref)

      Redix.command!(redis, ["MSET", "prefix:mset:k1", "v1", "other:mset:k2", "v2"])

      assert_receive {^ref, %Vdr.WatchEvent.Update{command: {:mset, _}}}, 2000
    end

    test "receives notifications for matching keys in RENAME", %{redis: redis} do
      ref_old = make_ref()
      ref_new = make_ref()

      Redix.command!(redis, ["SET", "prefix:rename:old", "value"])

      assert_within 1000 do
        assert {:ok, "value"} == Veidrodelis.get(vdr_id(), 0, "prefix:rename:old")
      end

      :ok = Veidrodelis.watch_prefix(vdr_id(), 0, "prefix:rename:old", ref_old)
      :ok = Veidrodelis.watch_prefix(vdr_id(), 0, "prefix:rename:new", ref_new)

      Redix.command!(redis, ["RENAME", "prefix:rename:old", "prefix:rename:new"])

      assert_receive {^ref_old, %Vdr.WatchEvent.Update{command: {:rename, _, _}}}, 2000
      assert_receive {^ref_new, %Vdr.WatchEvent.Update{command: {:rename, _, _}}}, 2000
    end

    test "FLUSHDB triggers prefix watch notifications for affected database", %{redis: redis} do
      ref_db0 = make_ref()
      ref_db1 = make_ref()

      :ok = Veidrodelis.watch_prefix(vdr_id(), 0, "prefix:flushdb:", ref_db0)
      :ok = Veidrodelis.watch_prefix(vdr_id(), 1, "prefix:flushdb:", ref_db1)

      Redix.command!(redis, ["FLUSHDB"])

      assert_receive {^ref_db0, %Vdr.WatchEvent.Update{command: {:flushdb}, db: 0}}, 2000
      refute_receive {^ref_db1, _}, 500
    end

    test "FLUSHALL triggers prefix watch notifications for all databases", %{redis: redis} do
      ref_db0 = make_ref()
      ref_db1 = make_ref()

      :ok = Veidrodelis.watch_prefix(vdr_id(), 0, "prefix:flushall:", ref_db0)
      :ok = Veidrodelis.watch_prefix(vdr_id(), 1, "prefix:flushall:", ref_db1)

      Redix.command!(redis, ["FLUSHALL"])

      assert_receive {^ref_db0, %Vdr.WatchEvent.Update{command: {:flushall}}}, 2000
      assert_receive {^ref_db1, %Vdr.WatchEvent.Update{command: {:flushall}}}, 2000
    end

    test "SWAPDB triggers prefix watch notifications for both databases", %{redis: redis} do
      ref_db0 = make_ref()
      ref_db1 = make_ref()

      :ok = Veidrodelis.watch_prefix(vdr_id(), 0, "prefix:swap:", ref_db0)
      :ok = Veidrodelis.watch_prefix(vdr_id(), 1, "prefix:swap:", ref_db1)

      Redix.command!(redis, ["SWAPDB", "0", "1"])

      assert_receive {^ref_db0, %Vdr.WatchEvent.Update{command: {:swapdb, 0, 1}, db: 0}}, 2000
      assert_receive {^ref_db1, %Vdr.WatchEvent.Update{command: {:swapdb, 0, 1}, db: 1}}, 2000
    end

    test "one command matching multiple keys sends one event per ref", %{redis: redis} do
      ref = make_ref()
      :ok = Veidrodelis.watch_prefix(vdr_id(), 0, "group:", ref)
      Redix.command!(redis, ~w(MSET group:a a group:b b))
      assert_receive {^ref, %Vdr.WatchEvent.Update{command: {:mset, _}}}, 1000
      refute_receive {^ref, %Vdr.WatchEvent.Update{}}, 100
    end
  end

  describe "transaction notifications" do
    @describetag timeout: 30_000

    setup %{redis: redis} do
      setup_veidrodelis(redis)
    end

    test "receives notifications for commands in transaction after commit", %{redis: redis} do
      ref1 = make_ref()
      ref2 = make_ref()

      # Watch two keys
      :ok = Veidrodelis.watch(vdr_id(), 0, "tx:key1", ref1)
      :ok = Veidrodelis.watch(vdr_id(), 0, "tx:key2", ref2)

      Redix.command!(redis, ["MULTI"])
      Redix.command!(redis, ["SET", "tx:key1", "value1"])
      Redix.command!(redis, ["SET", "tx:key2", "value2"])
      Redix.command!(redis, ["EXEC"])

      # Both notifications should arrive (order matters)
      assert_receive {^ref1, %Vdr.WatchEvent.Update{command: {:set, "tx:key1", _}}}, 2000
      assert_receive {^ref2, %Vdr.WatchEvent.Update{command: {:set, "tx:key2", _}}}, 2000
    end

    test "notifications sent in order for transaction", %{redis: redis} do
      ref = make_ref()

      # Watch a key
      :ok = Veidrodelis.watch(vdr_id(), 0, "tx:ordered", ref)

      # Execute transaction with multiple updates to same key
      Redix.command!(redis, ["MULTI"])
      Redix.command!(redis, ["SET", "tx:ordered", "first"])
      Redix.command!(redis, ["SET", "tx:ordered", "second"])
      Redix.command!(redis, ["SET", "tx:ordered", "third"])
      Redix.command!(redis, ["EXEC"])

      # Receive notifications in order
      assert_receive {^ref, %Vdr.WatchEvent.Update{command: {:set, _, "first"}}}, 2000
      assert_receive {^ref, %Vdr.WatchEvent.Update{command: {:set, _, "second"}}}, 2000
      assert_receive {^ref, %Vdr.WatchEvent.Update{command: {:set, _, "third"}}}, 2000
    end
  end

  describe "process monitoring" do
    @describetag timeout: 30_000

    setup %{redis: redis} do
      setup_veidrodelis(redis)
    end

    test "watches are cleaned up when watcher process exits", %{redis: redis} do
      # Spawn a process that will watch and then exit
      parent = self()
      ref = make_ref()

      pid =
        spawn(fn ->
          :ok = Veidrodelis.watch(vdr_id(), 0, "cleanup:key", ref)
          send(parent, :ready)
          # Process will exit
        end)

      # Wait for watch to be registered
      assert_receive :ready, 1000

      # Wait for process to exit
      Process.sleep(100)
      refute Process.alive?(pid)

      # Update key - no process should receive notification
      Redix.command!(redis, ["SET", "cleanup:key", "value"])

      # Wait a bit to ensure no notification would arrive
      refute_receive {^ref, _}, 1000
    end

    test "returns error when trying to watch same key twice from same process" do
      ref = make_ref()

      # First watch succeeds
      :ok = Veidrodelis.watch(vdr_id(), 0, "dup:key", ref)

      # Second watch with same key and pid fails
      {:error, :already_registered} = Veidrodelis.watch(vdr_id(), 0, "dup:key", ref)
    end

    test "unwatch returns error for non-existent watch" do
      {:error, :not_found} = Veidrodelis.unwatch(vdr_id(), 0, "nonexistent:key")
    end
  end

  describe "multi-key commands" do
    @describetag timeout: 30_000

    setup %{redis: redis} do
      setup_veidrodelis(redis)
    end

    test "receives notifications for all keys in MSET", %{redis: redis} do
      ref1 = make_ref()
      ref2 = make_ref()

      # Watch two keys
      :ok = Veidrodelis.watch(vdr_id(), 0, "mset:k1", ref1)
      :ok = Veidrodelis.watch(vdr_id(), 0, "mset:k2", ref2)

      # Execute MSET
      Redix.command!(redis, ["MSET", "mset:k1", "v1", "mset:k2", "v2"])

      # Both watchers should receive notification
      assert_receive {^ref1, %Vdr.WatchEvent.Update{command: {:mset, _}}}, 2000
      assert_receive {^ref2, %Vdr.WatchEvent.Update{command: {:mset, _}}}, 2000
    end

    test "receives notifications for source and destination in RENAME", %{redis: redis} do
      ref_old = make_ref()
      ref_new = make_ref()

      # Set initial value
      Redix.command!(redis, ["SET", "rename:old", "value"])

      # Wait for replication
      assert_within 1000 do
        assert {:ok, "value"} == Veidrodelis.get(vdr_id(), 0, "rename:old")
      end

      # Watch both old and new keys
      :ok = Veidrodelis.watch(vdr_id(), 0, "rename:old", ref_old)
      :ok = Veidrodelis.watch(vdr_id(), 0, "rename:new", ref_new)

      # Execute RENAME
      Redix.command!(redis, ["RENAME", "rename:old", "rename:new"])

      # Wait for RENAME to be replicated
      assert_within 1000 do
        assert {:ok, "value"} == Veidrodelis.get(vdr_id(), 0, "rename:new")
      end

      # Both watchers should receive notification (order doesn't matter)
      # Collect both notifications
      notifications =
        receive do
          {ref, msg} when ref in [ref_old, ref_new] ->
            [{ref, msg}]
        after
          2000 -> []
        end

      notifications =
        notifications ++
          receive do
            {ref, msg} when ref in [ref_old, ref_new] ->
              [{ref, msg}]
          after
            100 -> []
          end

      # Verify we got both notifications
      assert length(notifications) == 2,
             "Expected 2 notifications, got #{length(notifications)}: #{inspect(notifications)}"

      # Check that both refs are present
      refs = Enum.map(notifications, fn {ref, _} -> ref end)
      assert ref_old in refs
      assert ref_new in refs

      # Check that both are Rename commands
      Enum.each(notifications, fn {_ref, %Vdr.WatchEvent.Update{command: cmd, db: 0}} ->
        assert {:rename, _, _} = cmd
      end)
    end

    test "receives notifications for source and destination in list operations", %{redis: redis} do
      ref_src = make_ref()
      ref_dst = make_ref()

      # Set up source list
      Redix.command!(redis, ["LPUSH", "rpoplpush:src", "item1"])

      # Wait for replication
      assert_within 1000 do
        assert {:ok, 1} == Veidrodelis.llen(vdr_id(), 0, "rpoplpush:src")
      end

      # Watch both source and destination
      :ok = Veidrodelis.watch(vdr_id(), 0, "rpoplpush:src", ref_src)
      :ok = Veidrodelis.watch(vdr_id(), 0, "rpoplpush:dst", ref_dst)

      # Execute RPOPLPUSH
      Redix.command!(redis, ["RPOPLPUSH", "rpoplpush:src", "rpoplpush:dst"])

      # Both watchers should receive notification
      assert_receive {^ref_src, %Vdr.WatchEvent.Update{command: {:rpoplpush, _, _}}}, 2000
      assert_receive {^ref_dst, %Vdr.WatchEvent.Update{command: {:rpoplpush, _, _}}}, 2000
    end
  end

  describe "error cases" do
    @describetag timeout: 30_000

    setup %{redis: redis} do
      setup_veidrodelis(redis)
    end

    test "watch returns error for non-existent instance", %{} do
      {:error, :not_found} = Veidrodelis.watch(:nonexistent, 0, "key", :ref)
    end

    test "unwatch returns error for non-existent instance" do
      {:error, :not_found} = Veidrodelis.unwatch(:nonexistent, 0, "key")
    end
  end

  describe "sync command emulation" do
    @describetag timeout: 30_000

    setup %{redis: redis} do
      setup_veidrodelis(redis)
    end

    def wait_min_version(vdr_id, ref, key, min_version) do
      receive do
        {^ref, _command} ->
          {:ok, version} = Veidrodelis.get(vdr_id, 0, key)

          if String.to_integer(version) >= min_version do
            :ok
          else
            wait_min_version(vdr_id, ref, key, min_version)
          end
      after
        1000 -> {:error, :timeout}
      end
    end

    test "sync command emulation", %{redis: redis} do
      # Some initialization
      Redix.command!(redis, ["SET", "events_version", "0"])

      # We want to issue a command into redis and block until
      # the command is replicated to the Veidrodelis instance.

      # Here is a way to do it

      # 1. Watch the key
      ref = make_ref()
      :ok = Veidrodelis.watch(vdr_id(), 0, "events_version", ref)

      # 2. Issue the command in a multi transaction together with version increment
      ["OK", "QUEUED", "QUEUED", [_, version]] =
        Redix.pipeline!(redis, [
          ["MULTI"],
          ["LPUSH", "events", "myevent"],
          ["INCR", "events_version"],
          ["EXEC"]
        ])

      # 3. Wait for the version to be incremented locally
      :ok = wait_min_version(vdr_id(), ref, "events_version", version)

      # 4. Here we are sure that `["LPUSH", "events", "myevent"]` is replicated to the local Veidrodelis instance.
    end
  end

  # Waits until `count` events for `ref` are in the mailbox without receiving them.
  defp wait_for_pending_events(ref, count) do
    assert_within 2000 do
      {:messages, messages} = Process.info(self(), :messages)
      assert count == Enum.count(messages, &match?({^ref, _}, &1))
    end
  end
end
