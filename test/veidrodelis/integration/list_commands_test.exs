defmodule Veidrodelis.Integration.ListCommandsTest do
  @moduledoc """
  Integration tests for list commands.

  Triple comparison tests: verify that Redis value, TS value, and expected value are all equal.
  """

  use ExUnit.Case, async: false
  use CommandMatchers
  use IntegrationHelpers
  require Logger

  setup do
    setup_redis()
  end

  describe "list commands" do
    @describetag timeout: 30_000

    setup %{redis: redis} do
      setup_veidrodelis(redis)
    end

    test "LPUSHX replicates correctly", %{redis: redis} do
      Redix.command!(redis, ["LPUSH", "test_list", "a"])
      Redix.command!(redis, ["LPUSHX", "test_list", "b"])

      assert_within 1000 do
        expected = ["b", "a"]
        redis_list = Redix.command!(redis, ["LRANGE", "test_list", "0", "-1"])
        {:ok, ts_list} = Veidrodelis.lrange(vdr_id(), 0, "test_list", 0, -1)

        assert expected == redis_list
        assert expected == ts_list
      end
    end

    test "minimum signed count removes all matching list entries", %{redis: redis} do
      Redix.command!(redis, ~w(RPUSH lrem:min a b a))
      Redix.command!(redis, ~w(LREM lrem:min -9223372036854775807 a))

      assert_within 1000 do
        assert {:ok, ["b"]} == Veidrodelis.lrange(vdr_id(), 0, "lrem:min", 0, -1)
      end

      storage = Vdr.TS.create()

      assert [{:ok, _}, {:ok, _}] =
               Vdr.TS.tx(storage, [
                 {0, {:rpush, "list", ["a", "b", "a"]}},
                 {0, {:lrem, "list", -9_223_372_036_854_775_808, "a"}}
               ])

      assert {:ok, [{:ok, ["b"]}]} = Vdr.TS.read_tx(storage, 0, [{:lrange, "list", 0, -1}])
    end

    test "ranges entirely before or after a list are empty", %{redis: redis} do
      for {start, stop} <- [{3, 5}, {-5, -4}] do
        Redix.command!(redis, ~w(RPUSH range a b c))

        assert_within 1000 do
          assert {:ok, 3} = Veidrodelis.llen(vdr_id(), 0, "range")
        end

        assert {:ok, []} = Veidrodelis.lrange(vdr_id(), 0, "range", start, stop)
        Redix.command!(redis, ["LTRIM", "range", start, stop])

        assert_within 1000 do
          assert {:ok, 0} = Veidrodelis.llen(vdr_id(), 0, "range")
        end
      end
    end

    test "RPUSHX replicates correctly", %{redis: redis} do
      Redix.command!(redis, ["RPUSH", "test_list", "a"])
      Redix.command!(redis, ["RPUSHX", "test_list", "b"])

      assert_within 1000 do
        expected = ["a", "b"]
        redis_list = Redix.command!(redis, ["LRANGE", "test_list", "0", "-1"])
        {:ok, ts_list} = Veidrodelis.lrange(vdr_id(), 0, "test_list", 0, -1)

        assert expected == redis_list
        assert expected == ts_list
      end
    end

    test "LREM with positive count replicates correctly", %{redis: redis} do
      Redix.command!(redis, ["RPUSH", "rem_list", "x", "y", "x", "z", "x"])
      Redix.command!(redis, ["LREM", "rem_list", "2", "x"])

      assert_within 1000 do
        expected = ["y", "z", "x"]
        redis_list = Redix.command!(redis, ["LRANGE", "rem_list", "0", "-1"])
        {:ok, ts_list} = Veidrodelis.lrange(vdr_id(), 0, "rem_list", 0, -1)

        assert expected == redis_list
        assert expected == ts_list
      end
    end

    test "LREM with count = 0 removes all occurrences", %{redis: redis} do
      Redix.command!(redis, ["RPUSH", "rem_all_list", "a", "x", "b", "x", "c", "x"])
      Redix.command!(redis, ["LREM", "rem_all_list", "0", "x"])

      assert_within 1000 do
        expected = ["a", "b", "c"]
        redis_list = Redix.command!(redis, ["LRANGE", "rem_all_list", "0", "-1"])
        {:ok, ts_list} = Veidrodelis.lrange(vdr_id(), 0, "rem_all_list", 0, -1)

        assert expected == redis_list
        assert expected == ts_list
      end
    end

    test "LREM with negative count removes from tail", %{redis: redis} do
      Redix.command!(redis, ["RPUSH", "rem_neg_list", "x", "y", "x", "z", "x"])
      Redix.command!(redis, ["LREM", "rem_neg_list", "-2", "x"])

      assert_within 1000 do
        expected = ["x", "y", "z"]
        redis_list = Redix.command!(redis, ["LRANGE", "rem_neg_list", "0", "-1"])
        {:ok, ts_list} = Veidrodelis.lrange(vdr_id(), 0, "rem_neg_list", 0, -1)

        assert expected == redis_list
        assert expected == ts_list
      end
    end

    test "LTRIM with positive indices replicates correctly", %{redis: redis} do
      Redix.command!(redis, ["RPUSH", "trim_list", "a", "b", "c", "d", "e"])
      Redix.command!(redis, ["LTRIM", "trim_list", "1", "3"])

      assert_within 1000 do
        expected = ["b", "c", "d"]
        redis_list = Redix.command!(redis, ["LRANGE", "trim_list", "0", "-1"])
        {:ok, ts_list} = Veidrodelis.lrange(vdr_id(), 0, "trim_list", 0, -1)

        assert expected == redis_list
        assert expected == ts_list
      end
    end

    test "LTRIM with negative start index replicates correctly", %{redis: redis} do
      Redix.command!(redis, ["RPUSH", "trim_neg_start", "a", "b", "c", "d", "e"])
      Redix.command!(redis, ["LTRIM", "trim_neg_start", "-3", "-1"])

      assert_within 1000 do
        expected = ["c", "d", "e"]
        redis_list = Redix.command!(redis, ["LRANGE", "trim_neg_start", "0", "-1"])
        {:ok, ts_list} = Veidrodelis.lrange(vdr_id(), 0, "trim_neg_start", 0, -1)

        assert expected == redis_list
        assert expected == ts_list
      end
    end

    test "LTRIM with negative stop index replicates correctly", %{redis: redis} do
      Redix.command!(redis, ["RPUSH", "trim_neg_stop", "a", "b", "c", "d", "e"])
      Redix.command!(redis, ["LTRIM", "trim_neg_stop", "1", "-2"])

      assert_within 1000 do
        expected = ["b", "c", "d"]
        redis_list = Redix.command!(redis, ["LRANGE", "trim_neg_stop", "0", "-1"])
        {:ok, ts_list} = Veidrodelis.lrange(vdr_id(), 0, "trim_neg_stop", 0, -1)

        assert expected == redis_list
        assert expected == ts_list
      end
    end

    test "LTRIM with both negative indices replicates correctly", %{redis: redis} do
      Redix.command!(redis, ["RPUSH", "trim_both_neg", "a", "b", "c", "d", "e"])
      Redix.command!(redis, ["LTRIM", "trim_both_neg", "-4", "-2"])

      assert_within 1000 do
        expected = ["b", "c", "d"]
        redis_list = Redix.command!(redis, ["LRANGE", "trim_both_neg", "0", "-1"])
        {:ok, ts_list} = Veidrodelis.lrange(vdr_id(), 0, "trim_both_neg", 0, -1)

        assert expected == redis_list
        assert expected == ts_list
      end
    end

    test "LINSERT with BEFORE option replicates correctly", %{redis: redis} do
      Redix.command!(redis, ["RPUSH", "insert_list_before", "a", "c"])
      Redix.command!(redis, ["LINSERT", "insert_list_before", "BEFORE", "c", "b"])

      assert_within 1000 do
        expected = ["a", "b", "c"]
        redis_list = Redix.command!(redis, ["LRANGE", "insert_list_before", "0", "-1"])
        {:ok, ts_list} = Veidrodelis.lrange(vdr_id(), 0, "insert_list_before", 0, -1)

        assert expected == redis_list
        assert expected == ts_list
      end
    end

    test "LINSERT with AFTER option replicates correctly", %{redis: redis} do
      Redix.command!(redis, ["RPUSH", "insert_list_after", "a", "c"])
      Redix.command!(redis, ["LINSERT", "insert_list_after", "AFTER", "a", "b"])

      assert_within 1000 do
        expected = ["a", "b", "c"]
        redis_list = Redix.command!(redis, ["LRANGE", "insert_list_after", "0", "-1"])
        {:ok, ts_list} = Veidrodelis.lrange(vdr_id(), 0, "insert_list_after", 0, -1)

        assert expected == redis_list
        assert expected == ts_list
      end
    end

    test "LMOVE from RIGHT to LEFT replicates correctly", %{redis: redis} do
      Redix.command!(redis, ["RPUSH", "src_lmove_list", "a", "b", "c"])
      Redix.command!(redis, ["RPUSH", "dest_lmove_list", "x", "y"])
      Redix.command!(redis, ["LMOVE", "src_lmove_list", "dest_lmove_list", "RIGHT", "LEFT"])

      assert_within 1000 do
        expected_src = ["a", "b"]
        expected_dest = ["c", "x", "y"]

        redis_src = Redix.command!(redis, ["LRANGE", "src_lmove_list", "0", "-1"])
        redis_dest = Redix.command!(redis, ["LRANGE", "dest_lmove_list", "0", "-1"])
        {:ok, ts_src} = Veidrodelis.lrange(vdr_id(), 0, "src_lmove_list", 0, -1)
        {:ok, ts_dest} = Veidrodelis.lrange(vdr_id(), 0, "dest_lmove_list", 0, -1)

        assert expected_src == redis_src
        assert expected_src == ts_src

        assert expected_dest == redis_dest
        assert expected_dest == ts_dest
      end
    end

    test "LSET with positive index replicates correctly", %{redis: redis} do
      Redix.command!(redis, ["RPUSH", "set_list", "a", "b", "c", "d"])
      Redix.command!(redis, ["LSET", "set_list", "2", "X"])

      assert_within 1000 do
        expected = ["a", "b", "X", "d"]
        redis_list = Redix.command!(redis, ["LRANGE", "set_list", "0", "-1"])
        {:ok, ts_list} = Veidrodelis.lrange(vdr_id(), 0, "set_list", 0, -1)

        assert expected == redis_list
        assert expected == ts_list
      end
    end

    test "LSET with negative index replicates correctly", %{redis: redis} do
      Redix.command!(redis, ["RPUSH", "set_neg_list", "a", "b", "c", "d"])
      Redix.command!(redis, ["LSET", "set_neg_list", "-2", "Y"])

      assert_within 1000 do
        expected = ["a", "b", "Y", "d"]
        redis_list = Redix.command!(redis, ["LRANGE", "set_neg_list", "0", "-1"])
        {:ok, ts_list} = Veidrodelis.lrange(vdr_id(), 0, "set_neg_list", 0, -1)

        assert expected == redis_list
        assert expected == ts_list
      end
    end

    test "LSET with last element using -1 replicates correctly", %{redis: redis} do
      Redix.command!(redis, ["RPUSH", "set_last_list", "a", "b", "c"])
      Redix.command!(redis, ["LSET", "set_last_list", "-1", "Z"])

      assert_within 1000 do
        expected = ["a", "b", "Z"]
        redis_list = Redix.command!(redis, ["LRANGE", "set_last_list", "0", "-1"])
        {:ok, ts_list} = Veidrodelis.lrange(vdr_id(), 0, "set_last_list", 0, -1)

        assert expected == redis_list
        assert expected == ts_list
      end
    end

    test "RPOPLPUSH between different keys replicates correctly", %{redis: redis} do
      Redix.command!(redis, ["RPUSH", "src_list", "a", "b", "c"])
      Redix.command!(redis, ["RPUSH", "dest_list", "x", "y"])
      Redix.command!(redis, ["RPOPLPUSH", "src_list", "dest_list"])

      assert_within 1000 do
        expected_src = ["a", "b"]
        expected_dest = ["c", "x", "y"]

        redis_src = Redix.command!(redis, ["LRANGE", "src_list", "0", "-1"])
        redis_dest = Redix.command!(redis, ["LRANGE", "dest_list", "0", "-1"])
        {:ok, ts_src} = Veidrodelis.lrange(vdr_id(), 0, "src_list", 0, -1)
        {:ok, ts_dest} = Veidrodelis.lrange(vdr_id(), 0, "dest_list", 0, -1)

        assert expected_src == redis_src
        assert expected_src == ts_src

        assert expected_dest == redis_dest
        assert expected_dest == ts_dest
      end
    end

    test "RPOPLPUSH with same source and destination (circular) replicates correctly", %{
      redis: redis
    } do
      Redix.command!(redis, ["RPUSH", "circular_list", "a", "b", "c"])
      Redix.command!(redis, ["RPOPLPUSH", "circular_list", "circular_list"])

      assert_within 1000 do
        expected = ["c", "a", "b"]
        redis_list = Redix.command!(redis, ["LRANGE", "circular_list", "0", "-1"])
        {:ok, ts_list} = Veidrodelis.lrange(vdr_id(), 0, "circular_list", 0, -1)

        assert expected == redis_list
        assert expected == ts_list
      end
    end

    test "RPOPLPUSH with same key multiple times replicates correctly", %{redis: redis} do
      Redix.command!(redis, ["RPUSH", "rotate_list", "a", "b", "c", "d"])
      Redix.command!(redis, ["RPOPLPUSH", "rotate_list", "rotate_list"])
      Redix.command!(redis, ["RPOPLPUSH", "rotate_list", "rotate_list"])

      assert_within 1000 do
        expected = ["c", "d", "a", "b"]
        redis_list = Redix.command!(redis, ["LRANGE", "rotate_list", "0", "-1"])
        {:ok, ts_list} = Veidrodelis.lrange(vdr_id(), 0, "rotate_list", 0, -1)

        assert expected == redis_list
        assert expected == ts_list
      end
    end

    test "RPOP with count replicates correctly", %{redis: redis} do
      Redix.command!(redis, ["RPUSH", "rpop_count_list", "a", "b", "c", "d", "e"])
      # Pop 2 elements from the right
      Redix.command!(redis, ["RPOP", "rpop_count_list", "2"])

      assert_within 1000 do
        expected = ["a", "b", "c"]
        redis_list = Redix.command!(redis, ["LRANGE", "rpop_count_list", "0", "-1"])
        {:ok, ts_list} = Veidrodelis.lrange(vdr_id(), 0, "rpop_count_list", 0, -1)

        assert expected == redis_list
        assert expected == ts_list
      end
    end

    test "LRANGE with various indices works correctly", %{redis: redis} do
      Redix.command!(redis, ["RPUSH", "mylist", "a", "b", "c", "d", "e"])

      assert_within 1000 do
        # Test various range queries
        assert {:ok, ["a", "b", "c"]} == Veidrodelis.lrange(vdr_id(), 0, "mylist", 0, 2)
        assert {:ok, ["d", "e"]} == Veidrodelis.lrange(vdr_id(), 0, "mylist", -2, -1)
        assert {:ok, ["b", "c", "d"]} == Veidrodelis.lrange(vdr_id(), 0, "mylist", 1, 3)

        assert {:ok, ["a", "b", "c", "d", "e"]} ==
                 Veidrodelis.lrange(vdr_id(), 0, "mylist", 0, -1)

        # Non-existent list returns empty
        assert {:ok, []} == Veidrodelis.lrange(vdr_id(), 0, "nonexistent", 0, -1)
      end
    end

    test "handles empty list operations", %{redis: redis} do
      # Create and then empty a list
      Redix.command!(redis, ["RPUSH", "mylist", "a"])
      Redix.command!(redis, ["LPOP", "mylist"])

      assert_within 1000 do
        # Verify empty list (key should be deleted)
        assert {:ok, 0} == Veidrodelis.llen(vdr_id(), 0, "mylist")
        assert {:ok, []} == Veidrodelis.lrange(vdr_id(), 0, "mylist", 0, -1)
      end
    end

    test "handles list type mismatches", %{redis: redis} do
      # Create a string key
      Redix.command!(redis, ["SET", "mystring", "value"])

      assert_within 1000 do
        assert {:ok, "value"} == Veidrodelis.get(vdr_id(), 0, "mystring")
      end

      # Trying to access string as list should return error
      assert {:error, "WRONGTYPE: Operation against a key holding the wrong kind of value"} ==
               Veidrodelis.llen(vdr_id(), 0, "mystring")

      assert {:error, "WRONGTYPE: Operation against a key holding the wrong kind of value"} ==
               Veidrodelis.lrange(vdr_id(), 0, "mystring", 0, -1)
    end
  end
end
