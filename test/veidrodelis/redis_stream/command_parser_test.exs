defmodule Vdr.RedisStream.CommandParserTest do
  use ExUnit.Case, async: true

  alias Vdr.RedisStream.CommandParser

  describe "parse/1" do
    test "SET command" do
      result = CommandParser.parse(["SET", "mykey", "myvalue"])
      assert {:ok, {:set, "mykey", "myvalue"}, ["mykey"]} = result
    end

    test "SINTERSTORE command - should include all keys" do
      # Redis format: SINTERSTORE destination key [key ...]
      # No numkeys parameter!
      result = CommandParser.parse(["SINTERSTORE", "dest", "key1", "key2", "key3"])

      assert {:ok, {:sinterstore, "dest", ["key1", "key2", "key3"]},
              ["dest", "key1", "key2", "key3"]} =
               result
    end

    test "SUNIONSTORE command - should include all keys" do
      result = CommandParser.parse(["SUNIONSTORE", "dest", "keyA", "keyB"])

      assert {:ok, {:sunionstore, "dest", ["keyA", "keyB"]}, ["dest", "keyA", "keyB"]} =
               result
    end

    test "SDIFFSTORE command - should include all keys" do
      result = CommandParser.parse(["SDIFFSTORE", "dest", "base", "sub1", "sub2"])

      assert {:ok, {:sdiffstore, "dest", ["base", "sub1", "sub2"]},
              ["dest", "base", "sub1", "sub2"]} =
               result
    end

    test "ZUNIONSTORE command - has numkeys parameter" do
      # Redis format: ZUNIONSTORE destination numkeys key [key ...]
      result = CommandParser.parse(["ZUNIONSTORE", "dest", "2", "key1", "key2"])

      # CommandParser currently doesn't handle numkeys, so this will fail
      # We'll fix this as part of the refactoring
      assert {:ok, {:zunionstore, "dest", ["key1", "key2"], [1.0, 1.0], :sum},
              ["dest", "key1", "key2"]} =
               result
    end

    test "ZADD with inf score" do
      result = CommandParser.parse(["ZADD", "myzset", "inf", "member1"])
      assert {:ok, {:zadd, "myzset", [{:pos_inf, "member1"}], []}, ["myzset"]} = result
    end

    test "ZADD with +inf score" do
      result = CommandParser.parse(["ZADD", "myzset", "+inf", "member1"])
      assert {:ok, {:zadd, "myzset", [{:pos_inf, "member1"}], []}, ["myzset"]} = result
    end

    test "ZADD with -inf score" do
      result = CommandParser.parse(["ZADD", "myzset", "-inf", "member1"])
      assert {:ok, {:zadd, "myzset", [{:neg_inf, "member1"}], []}, ["myzset"]} = result
    end

    test "ZADD with nan score" do
      result = CommandParser.parse(["ZADD", "myzset", "nan", "member1"])
      assert {:ok, {:zadd, "myzset", [{:nan, "member1"}], []}, ["myzset"]} = result
    end

    test "ZINCRBY with positive increment" do
      result = CommandParser.parse(["ZINCRBY", "myzset", "5.5", "member1"])

      assert {:ok, {:zincrby, "myzset", 5.5, "member1"}, ["myzset"]} =
               result
    end

    test "ZINCRBY with negative increment" do
      result = CommandParser.parse(["ZINCRBY", "myzset", "-2.5", "counter"])

      assert {:ok, {:zincrby, "myzset", -2.5, "counter"}, ["myzset"]} =
               result
    end

    test "ZINCRBY with integer increment" do
      result = CommandParser.parse(["ZINCRBY", "myzset", "10", "member1"])

      assert {:ok, {:zincrby, "myzset", 10.0, "member1"}, ["myzset"]} =
               result
    end

    test "LPUSH command" do
      result = CommandParser.parse(["LPUSH", "mylist", "v1", "v2", "v3"])
      assert {:ok, {:lpush, "mylist", ["v1", "v2", "v3"]}, ["mylist"]} = result
    end

    test "HSET command" do
      result = CommandParser.parse(["HSET", "myhash", "f1", "v1", "f2", "v2"])

      assert {:ok, {:hmset, "myhash", [{"f1", "v1"}, {"f2", "v2"}]}, ["myhash"]} =
               result
    end

    test "DEL command" do
      result = CommandParser.parse(["DEL", "key1", "key2"])
      assert {:ok, {:del, ["key1", "key2"]}, ["key1", "key2"]} = result
    end

    test "marks function, Pub/Sub and stream commands as ignored" do
      for command <- [
            ~w(FUNCTION FLUSH),
            ~w(PUBLISH channel message),
            ~w(SPUBLISH channel message),
            ~w(XADD stream 1-0 field value)
          ] do
        assert {:ok, {:ignored, ^command}, []} = CommandParser.parse(command)
      end
    end

    test "unknown command returns Generic" do
      result = CommandParser.parse(["UNKNOWN", "arg1", "arg2"])
      assert {:ok, {:generic, ["UNKNOWN", "arg1", "arg2"]}, []} = result
    end
  end

  # Redis forwards client arguments verbatim, so keywords keep the client's case.
  describe "keywords and numbers in client case" do
    test "ZUNIONSTORE and ZINTERSTORE use numkeys and case-insensitive keywords" do
      assert {:ok, {:zunionstore, "dest", ["weights", "b"], [2.0, 0.5], :max}, _} =
               CommandParser.parse([
                 "ZUNIONSTORE",
                 "dest",
                 "2",
                 "weights",
                 "b",
                 "weights",
                 "2",
                 ".5",
                 "aggregate",
                 "max"
               ])

      assert {:ok, {:zinterstore, "dest", ["a"], [1.0], :min}, ["dest", "a"]} =
               CommandParser.parse(["ZINTERSTORE", "dest", "1", "a", "Aggregate", "Min"])
    end

    test "FIELDS keyword in hash field commands" do
      assert {:ok, {:hsetex, "h", :nx, [{"f", "v"}]}, ["h"]} =
               CommandParser.parse(["HSETEX", "h", "fnx", "pxat", "1", "fields", "1", "f", "v"])

      assert {:ok, {:hpexpireat, "h", 1, :gt, ["f"]}, ["h"]} =
               CommandParser.parse(["HPEXPIREAT", "h", "1", "gt", "Fields", "1", "f"])

      assert {:ok, {:hpersist, "h", ["f"]}, ["h"]} =
               CommandParser.parse(["HPERSIST", "h", "fields", "1", "f"])

      assert {:ok, {:hgetdel, "h", ["f"]}, ["h"]} =
               CommandParser.parse(["HGETDEL", "h", "fields", "1", "f"])
    end

    test "scores accept every spelling Redis accepts" do
      assert {:ok, {:zadd, "z", members, []}, ["z"]} =
               CommandParser.parse([
                 "ZADD",
                 "z",
                 "INF",
                 "a",
                 "-Infinity",
                 "b",
                 ".5",
                 "c",
                 "+.25",
                 "d",
                 "-1e3",
                 "e",
                 "7",
                 "f",
                 "+7.",
                 "g"
               ])

      assert [
               {:pos_inf, "a"},
               {:neg_inf, "b"},
               {0.5, "c"},
               {0.25, "d"},
               {-1000.0, "e"},
               {7.0, "f"},
               {7.0, "g"}
             ] == members

      assert {:ok, {:zremrangebyscore, "z", :unbounded, {:excluded, :infinity}}, ["z"]} =
               CommandParser.parse(["ZREMRANGEBYSCORE", "z", "-INF", "(+Inf"])
    end

    test "scores Redis would reject raise instead of becoming 0.0" do
      assert_raise ArgumentError, fn -> CommandParser.parse(["ZADD", "z", "abc", "m"]) end
      assert_raise ArgumentError, fn -> CommandParser.parse(["ZINCRBY", "z", "1x", "m"]) end
    end
  end
end
