defmodule Vdr.RedisStream.RDBTest do
  @moduledoc """
  Tests for RDB parsing by generating data in Valkey and verifying Veidrodelis receives it correctly.

  This test exercises all RDB data types supported by rdb.rs:
  - Strings (integer, embstr, raw, LZF-compressed)
  - Lists (listpack, quicklist, quicklist v2)
  - Sets (intset, hashtable, listpack)
  - Sorted sets (ziplist/listpack, skiplist)
  - Hashes (listpack, hashtable)
  """

  use ExUnit.Case, async: false

  @valkey [host: "localhost", port: 16378]

  use CommandMatchers
  require Logger
  import Bitwise

  @id "rdb_test_id"

  setup do
    {:ok, valkey} = Redix.start_link(@valkey)
    Redix.command!(valkey, ["FLUSHALL"])

    {:ok, valkey: valkey}
  end

  @doc """
  Issues commands to create diverse data types that will be saved in RDB format.
  Uses various encodings to ensure comprehensive RDB coverage.
  """
  def issue_rdb_diverse_commands(valkey) do
    # ===== String Commands - Various Encodings =====
    # Integer-encoded string (small integer values are encoded efficiently)
    Redix.command!(valkey, ["SET", "str_int", "1234567890"])

    # embstr string (short strings use embedded string encoding)
    Redix.command!(valkey, ["SET", "str_embstr", "this is a short embstr string"])

    # Raw string (longer strings use raw encoding)
    long_string =
      String.duplicate("This string is intentionally made very long to force raw encoding. ", 20)

    Redix.command!(valkey, ["SET", "str_raw", long_string])

    # LZF-compressed string (highly compressible data triggers compression)
    compressible = String.duplicate("a", 1000)
    Redix.command!(valkey, ["SET", "str_compressible_lzf", compressible])

    # String with expiration
    Redix.command!(valkey, ["SET", "str_with_expire", "will_expire"])

    Redix.command!(valkey, [
      "PEXPIREAT",
      "str_with_expire",
      "#{System.os_time(:millisecond) + 86_400_000}"
    ])

    # ===== List Commands - Various Encodings =====
    # Listpack-encoded list (small lists use listpack)
    Redix.command!(valkey, ["RPUSH", "list_listpack", "first", "second", "third", "4", "five"])

    # Quicklist with big element (forces quicklist encoding)
    big_element =
      "This single element is intentionally large to force quicklist encoding with LZF compression. It exceeds the list-max-listpack-size setting. " <>
        String.duplicate("X", 500)

    Redix.command!(valkey, ["RPUSH", "list_quicklist_big_element", big_element])

    # Quicklist with many elements
    Enum.each(1..78, fn i ->
      suffix =
        if i <= 26, do: <<?a + i - 1>>, else: <<?a + rem(i - 1, 26) - 1>> <> "#{div(i - 1, 26)}"

      Redix.command!(valkey, ["RPUSH", "list_quicklist_many_elements", suffix])
    end)

    # Guaranteed quicklist (multiple elements that exceed listpack limits)
    Redix.command!(valkey, ["RPUSH", "list_guaranteed_quicklist", "alpha", "beta", "gamma"])

    # ===== Hash Commands - Various Encodings =====
    # Listpack-encoded hash (small hashes use listpack)
    Redix.command!(valkey, [
      "HSET",
      "hash_listpack",
      "field1",
      "value1",
      "name",
      "valkey",
      "version",
      "7.2"
    ])

    # Hashtable-encoded hash (large field values force hashtable)
    Redix.command!(valkey, ["HSET", "hash_hashtable", "field1", "value1"])

    large_value =
      "This is an extremely long value that will force hashtable encoding for this hash field. " <>
        String.duplicate("Y", 200)

    Redix.command!(valkey, ["HSET", "hash_hashtable", "field2", large_value])

    # ===== Set Commands - Various Encodings =====
    # Intset-encoded set (small integers use intset, 16-bit)
    Redix.command!(valkey, ["SADD", "set_intset", "100", "200", "300", "42", "999", "10000"])

    # Intset with larger integers that force 32-bit encoding
    Redix.command!(valkey, ["SADD", "set_intset_32bit", "100000", "500000", "999999"])

    # Intset with very large integers that force 64-bit encoding
    Redix.command!(valkey, [
      "SADD",
      "set_intset_64bit",
      "10000000000",
      "50000000000",
      "99999999999"
    ])

    # Hashtable-encoded set (strings use hashtable)
    Redix.command!(valkey, [
      "SADD",
      "set_hashtable",
      "apple",
      "banana",
      "cherry",
      "123",
      "another-string"
    ])

    # ===== Sorted Set Commands - Various Encodings =====
    # Listpack-encoded zset (small zsets use listpack)
    Redix.command!(valkey, ["ZADD", "zset_listpack", "1.0", "one", "2.0", "two", "3.0", "three"])

    # Skiplist-encoded zset (larger zsets or larger values use skiplist)
    Redix.command!(valkey, ["ZADD", "zset_skiplist", "1.0", "member_one", "2.0", "member_two"])

    long_member =
      "This is an exceptionally long member name that will force skiplist encoding instead of listpack. " <>
        String.duplicate("Z", 200)

    Redix.command!(valkey, ["ZADD", "zset_skiplist", "3.0", long_member])

    # Store long_member for later verification
    Process.put(:long_member, long_member)

    # ===== Hash with Per-Field TTLs (Valkey 9.0+) =====
    # Tests RDB_TYPE_HASH_2 (type 22) - hash with field-level expiration
    # Create hash with per-field TTLs using HEXPIRE command
    Redix.command!(valkey, ["HSET", "hash_with_ttl", "field1", "value1", "field2", "value2"])

    # Set expiration on individual fields (this creates RDB_TYPE_HASH_2 in RDB)
    # HEXPIRE key field seconds
    Redix.command!(valkey, ["HEXPIRE", "hash_with_ttl", "3600", "FIELDS", "1", "field1"])

    # Ensure all data is persisted
    Redix.command!(valkey, ["SAVE"])
  end

  @doc """
  Issues commands to create unsupported data types (streams, HyperLogLog, etc.)
  to verify that the RDB parser correctly skips them without crashing.
  """
  def issue_unsupported_types_commands(valkey) do
    # Create a stream (RDB type 15 - STREAM_LISTPACKS)
    # Streams are not supported by Veidrodelis
    try do
      Redix.command!(valkey, ["XADD", "test_stream", "*", "field1", "value1", "field2", "value2"])
      Redix.command!(valkey, ["XADD", "test_stream", "*", "field3", "value3"])
      Logger.info("Created stream 'test_stream'")
    catch
      :error, %{reason: :unknown_command} ->
        Logger.warning("XADD not supported - skipping stream creation")
    end

    Redix.command!(valkey, ["PFADD", "test_hll", "element1", "element2", "element3"])

    Redix.command!(valkey, ["SETBIT", "test_bitmap", "100", "1"])
    Redix.command!(valkey, ["SETBIT", "test_bitmap", "200", "1"])
    Redix.command!(valkey, ["SETBIT", "test_bitmap", "1000", "1"])

    Redix.command!(valkey, ["XADD", "test_stream_cg", "*", "data", "value1"])
    Redix.command!(valkey, ["XGROUP", "CREATE", "test_stream_cg", "mygroup", "$"])
    Redix.command!(valkey, ["XADD", "test_stream_cg", "*", "data", "value2"])

    # Persist all data
    Redix.command!(valkey, ["SAVE"])
  end

  describe "RDB data replication via Veidrodelis" do
    @tag timeout: 30_000
    test "replicates all data types from RDB snapshot", %{valkey: valkey} do
      Logger.info("=== Phase 1: Creating diverse dataset for RDB ===")
      issue_rdb_diverse_commands(valkey)

      Logger.info("=== Phase 2: Starting Veidrodelis and waiting for RDB sync ===")

      opts = [
        id: @id,
        backend: {:redis, [host: @valkey[:host], port: @valkey[:port]]}
      ]

      {:ok, vdr} = Veidrodelis.start_link(opts)

      assert_within 5000 do
        assert :streaming == Veidrodelis.Redis.get_replication_state(vdr)
      end

      # Wait for data to be fully processed
      Process.sleep(200)

      Logger.info("=== Phase 3: Verifying all data types from RDB ===")

      # ===== String Verification =====
      assert {:ok, "1234567890"} == Veidrodelis.get(@id, 0, "str_int")
      assert {:ok, "this is a short embstr string"} == Veidrodelis.get(@id, 0, "str_embstr")

      {:ok, raw_str} = Veidrodelis.get(@id, 0, "str_raw")
      assert is_binary(raw_str)
      assert raw_str =~ "This string is intentionally made very long"

      {:ok, lzf_str} = Veidrodelis.get(@id, 0, "str_compressible_lzf")
      assert byte_size(lzf_str) >= 1000
      assert String.to_charlist(lzf_str) |> Enum.all?(&(&1 == ?a))

      # String with expiration should still have value
      assert {:ok, "will_expire"} == Veidrodelis.get(@id, 0, "str_with_expire")

      # ===== List Verification =====
      # Listpack-encoded list
      assert {:ok, 5} == Veidrodelis.llen(@id, 0, "list_listpack")
      {:ok, listpack_items} = Veidrodelis.lrange(@id, 0, "list_listpack", 0, -1)
      assert "first" in listpack_items
      assert "second" in listpack_items
      assert "third" in listpack_items
      assert "4" in listpack_items
      assert "five" in listpack_items

      # Quicklist with big element
      assert {:ok, 1} == Veidrodelis.llen(@id, 0, "list_quicklist_big_element")
      {:ok, [big_elem]} = Veidrodelis.lrange(@id, 0, "list_quicklist_big_element", 0, -1)
      assert byte_size(big_elem) > 100
      assert big_elem =~ "This single element"

      # Quicklist with many elements
      assert {:ok, 78} == Veidrodelis.llen(@id, 0, "list_quicklist_many_elements")
      {:ok, many_items} = Veidrodelis.lrange(@id, 0, "list_quicklist_many_elements", 0, -1)
      assert "a" in many_items
      assert "z" in many_items
      # After z (i=26), we get `a, a1, b1, ..., `1 (backtick+1), `2, a2, etc.
      assert "a1" in many_items
      # backtick followed by 2
      assert "`2" in many_items

      # Guaranteed quicklist
      assert {:ok, 3} == Veidrodelis.llen(@id, 0, "list_guaranteed_quicklist")
      {:ok, quicklist_items} = Veidrodelis.lrange(@id, 0, "list_guaranteed_quicklist", 0, -1)
      assert "alpha" in quicklist_items
      assert "beta" in quicklist_items
      assert "gamma" in quicklist_items

      # ===== Hash Verification =====
      # Listpack-encoded hash
      assert {:ok, 3} == Veidrodelis.hlen(@id, 0, "hash_listpack")
      assert {:ok, "value1"} == Veidrodelis.hget(@id, 0, "hash_listpack", "field1")
      assert {:ok, "valkey"} == Veidrodelis.hget(@id, 0, "hash_listpack", "name")
      assert {:ok, "7.2"} == Veidrodelis.hget(@id, 0, "hash_listpack", "version")

      # Hashtable-encoded hash
      assert {:ok, 2} == Veidrodelis.hlen(@id, 0, "hash_hashtable")
      assert {:ok, "value1"} == Veidrodelis.hget(@id, 0, "hash_hashtable", "field1")
      {:ok, large_val} = Veidrodelis.hget(@id, 0, "hash_hashtable", "field2")
      assert byte_size(large_val) > 100
      assert large_val =~ "extremely long"

      # ===== Set Verification =====
      # Intset-encoded set
      assert {:ok, 6} == Veidrodelis.scard(@id, 0, "set_intset")
      {:ok, intset_members} = Veidrodelis.smembers(@id, 0, "set_intset")
      assert "100" in intset_members
      assert "200" in intset_members
      assert "300" in intset_members
      assert "42" in intset_members
      assert "999" in intset_members
      assert "10000" in intset_members

      # Intset 32-bit encoded set
      assert {:ok, 3} == Veidrodelis.scard(@id, 0, "set_intset_32bit")
      {:ok, intset32_members} = Veidrodelis.smembers(@id, 0, "set_intset_32bit")
      assert "100000" in intset32_members
      assert "500000" in intset32_members
      assert "999999" in intset32_members

      # Intset 64-bit encoded set
      assert {:ok, 3} == Veidrodelis.scard(@id, 0, "set_intset_64bit")
      {:ok, intset64_members} = Veidrodelis.smembers(@id, 0, "set_intset_64bit")
      assert "10000000000" in intset64_members
      assert "50000000000" in intset64_members
      assert "99999999999" in intset64_members

      # Hashtable-encoded set
      assert {:ok, 5} == Veidrodelis.scard(@id, 0, "set_hashtable")
      {:ok, hashtable_members} = Veidrodelis.smembers(@id, 0, "set_hashtable")
      assert "apple" in hashtable_members
      assert "banana" in hashtable_members
      assert "cherry" in hashtable_members
      assert "123" in hashtable_members
      assert "another-string" in hashtable_members

      # ===== Hash with Per-Field TTL Verification (Valkey 9.0+) =====
      # Tests RDB_TYPE_HASH_2 (type 22) - hash with field-level expiration
      assert {:ok, 2} == Veidrodelis.hlen(@id, 0, "hash_with_ttl")
      assert {:ok, "value1"} == Veidrodelis.hget(@id, 0, "hash_with_ttl", "field1")
      assert {:ok, "value2"} == Veidrodelis.hget(@id, 0, "hash_with_ttl", "field2")

      # ===== Sorted Set Verification =====
      # Listpack-encoded zset
      assert {:ok, 3} == Veidrodelis.zcard(@id, 0, "zset_listpack")
      assert {:ok, 1.0} == Veidrodelis.zscore(@id, 0, "zset_listpack", "one")
      assert {:ok, 2.0} == Veidrodelis.zscore(@id, 0, "zset_listpack", "two")
      assert {:ok, 3.0} == Veidrodelis.zscore(@id, 0, "zset_listpack", "three")

      # Skiplist-encoded zset
      assert {:ok, 3} == Veidrodelis.zcard(@id, 0, "zset_skiplist")
      assert {:ok, 1.0} == Veidrodelis.zscore(@id, 0, "zset_skiplist", "member_one")
      assert {:ok, 2.0} == Veidrodelis.zscore(@id, 0, "zset_skiplist", "member_two")
      long_member = Process.get(:long_member)
      {:ok, long_member_score} = Veidrodelis.zscore(@id, 0, "zset_skiplist", long_member)
      assert long_member_score == 3.0

      Logger.info("=== RDB test completed successfully ===")

      Veidrodelis.stop(vdr)
    end
  end

  # Writes collections past every listpack/intset limit and values large enough to
  # need 32-bit RDB lengths, LZF compression, plain quicklist nodes and many TCP
  # segments. Returns {key, type, allowed_encodings} for verification.
  defp write_large_entries(valkey, prefix) do
    key = &(prefix <> &1)
    members = for i <- 1..1000, do: "member:#{i}"
    big_member = String.duplicate("m", 20_000)
    long_key = key.(String.duplicate("k", 10_000))

    commands = [
      ["SADD", key.("set_strings") | [big_member | members]],
      ["SADD", key.("set_ints") | Enum.map(-300..300, &Integer.to_string(&1 * 1000))],
      ["HSET", key.("hash") | Enum.flat_map(members, &[&1, "value:" <> &1])],
      ["HSET", key.("hash_big_value"), "field", :crypto.strong_rand_bytes(100_000)],
      ["ZADD", key.("zset") | Enum.flat_map(1..1000, &["#{&1 / 8}", "member:#{&1}"])],
      ["ZADD", key.("zset"), "-inf", big_member, "inf", "member:inf"],
      ["RPUSH", key.("list") | Enum.map(1..20_000, &"item:#{&1}")],
      ["RPUSH", key.("list_plain_nodes") | Enum.map(1..3, &String.duplicate("#{&1}", 20_000))],
      ["SET", key.("string_random"), :crypto.strong_rand_bytes(2_000_000)],
      ["SET", key.("string_compressible"), String.duplicate("abc", 700_000)],
      ["SET", long_key, "value_of_long_key"]
    ]

    Redix.pipeline!(valkey, commands, timeout: 30_000)

    [
      {key.("set_strings"), :set, "hashtable"},
      {key.("set_ints"), :set, "hashtable"},
      {key.("hash"), :hash, "hashtable"},
      {key.("hash_big_value"), :hash, "hashtable"},
      {key.("zset"), :zset, ["skiplist", "btree"]},
      {key.("list"), :list, "quicklist"},
      {key.("list_plain_nodes"), :list, "quicklist"},
      {key.("string_random"), :string, "raw"},
      {key.("string_compressible"), :string, "raw"},
      {long_key, :string, ["embstr", "raw"]}
    ]
  end

  defp assert_large_entries_replicated(valkey, id, entries) do
    for {key, type, encodings} <- entries do
      assert Redix.command!(valkey, ["OBJECT", "ENCODING", key]) in List.wrap(encodings)
      assert expected_value(valkey, type, key) == replicated_value(id, type, key)
    end
  end

  defp expected_value(valkey, :string, key), do: Redix.command!(valkey, ["GET", key])

  defp expected_value(valkey, :list, key),
    do: Redix.command!(valkey, ["LRANGE", key, "0", "-1"], timeout: 30_000)

  defp expected_value(valkey, :set, key),
    do: MapSet.new(Redix.command!(valkey, ["SMEMBERS", key]))

  defp expected_value(valkey, :hash, key) do
    Redix.command!(valkey, ["HGETALL", key])
    |> Enum.chunk_every(2)
    |> Map.new(fn [field, value] -> {field, value} end)
  end

  defp expected_value(valkey, :zset, key) do
    Redix.command!(valkey, ["ZRANGE", key, "0", "-1", "WITHSCORES"])
    |> Enum.chunk_every(2)
    |> Enum.map(fn [member, score] -> {member, parse_score(score)} end)
  end

  defp replicated_value(id, :string, key), do: unwrap(Veidrodelis.get(id, 0, key))
  defp replicated_value(id, :list, key), do: unwrap(Veidrodelis.lrange(id, 0, key, 0, -1))
  defp replicated_value(id, :set, key), do: MapSet.new(unwrap(Veidrodelis.smembers(id, 0, key)))
  defp replicated_value(id, :hash, key), do: Map.new(unwrap(Veidrodelis.hgetall(id, 0, key)))
  defp replicated_value(id, :zset, key), do: unwrap(Veidrodelis.zrange(id, 0, key, 0, -1))

  defp unwrap({:ok, value}), do: value

  defp parse_score("inf"), do: :pos_inf
  defp parse_score("-inf"), do: :neg_inf

  defp parse_score(score) do
    {value, ""} = Float.parse(score)
    value
  end

  describe "large entries" do
    @tag :slow
    @tag timeout: 180_000
    test "replicates two-million-element lists from snapshot and stream", %{valkey: redis} do
      write_list = fn key ->
        for batch <- 1..40 do
          elements = List.duplicate(Integer.to_string(batch), 50_000)

          assert Redix.command!(redis, ["RPUSH", key | elements], timeout: 30_000) ==
                   batch * 50_000
        end
      end

      write_list.("large:snapshot")
      id = :large_list_projection
      {:ok, _} = Veidrodelis.start_link(id: id, backend: {:redis, @valkey})

      assert_within 60_000 do
        assert {:ok, 2_000_000} = Veidrodelis.llen(id, 0, "large:snapshot")
      end

      write_list.("large:stream")

      assert_within 60_000 do
        assert {:ok, 2_000_000} = Veidrodelis.llen(id, 0, "large:stream")
      end

      for key <- ["large:snapshot", "large:stream"], index <- [0, 49_999, 50_000, -1] do
        assert {:ok, [Redix.command!(redis, ["LINDEX", key, index])]} ==
                 Veidrodelis.lrange(id, 0, key, index, index)
      end
    end

    @tag timeout: 120_000
    test "replicates large keys, values and collections from snapshot and stream", %{
      valkey: valkey
    } do
      snapshot_entries = write_large_entries(valkey, "snap:")

      id = "large_entries_test_id"

      {:ok, vdr} =
        Veidrodelis.start_link(
          id: id,
          backend: {:redis, [host: @valkey[:host], port: @valkey[:port]]}
        )

      assert_within 30_000 do
        assert :streaming == Veidrodelis.Redis.get_replication_state(vdr)
      end

      assert_large_entries_replicated(valkey, id, snapshot_entries)

      stream_entries = write_large_entries(valkey, "live:")

      assert_within 30_000 do
        {last_key, :string, _} = List.last(stream_entries)
        assert {:ok, "value_of_long_key"} == Veidrodelis.get(id, 0, last_key)
      end

      assert_large_entries_replicated(valkey, id, stream_entries)

      Veidrodelis.stop(vdr)
    end
  end

  describe "RDB parser streaming API" do
    test "requires checksum after EOF" do
      # Create minimal valid RDB (header + EOF + 8-byte checksum)
      minimal_rdb = <<"REDIS", "0012", 255, 0, 0, 0, 0, 0, 0, 0, 0>>

      parser = Vdr.RedisStream.RDB.create()

      # First call should return empty commands (EOF reached)
      # With Rust implementation, when EOF is reached, parser is not returned
      result = Vdr.RedisStream.RDB.data(parser, minimal_rdb)

      # Should return {:ok, commands} without parser (indicating finished)
      case result do
        {:ok, _commands} ->
          # EOF reached, this is correct
          assert true

        {:ok, _commands, _parser} ->
          # Should not happen with minimal RDB that has immediate EOF
          flunk("Expected EOF to be reached")

        {:error, reason} ->
          flunk("Unexpected error: #{inspect(reason)}")
      end
    end

    test "rejects RDB without checksum" do
      # Create invalid RDB (header + EOF but NO checksum)
      rdb_no_checksum = <<"REDIS", "0012", 255>>

      parser = Vdr.RedisStream.RDB.create()
      result = Vdr.RedisStream.RDB.data(parser, rdb_no_checksum)

      # Should return {:ok, [], parser} indicating more data needed (waiting for checksum)
      case result do
        {:ok, commands, _parser} ->
          # Parser is waiting for checksum, not finished
          assert commands == []

        {:ok, _commands} ->
          # Should NOT finish without checksum
          flunk("Parser should not finish without checksum")

        {:error, _reason} ->
          # Also acceptable - could error immediately
          assert true
      end
    end

    test "rejects RDB with incomplete checksum" do
      # Create invalid RDB (header + EOF + only 4 bytes of checksum)
      rdb_partial_checksum = <<"REDIS", "0012", 255, 0, 0, 0, 0>>

      parser = Vdr.RedisStream.RDB.create()
      result = Vdr.RedisStream.RDB.data(parser, rdb_partial_checksum)

      # Should return {:ok, [], parser} indicating more data needed
      case result do
        {:ok, commands, _parser} ->
          # Parser is waiting for remaining checksum bytes
          assert commands == []

        {:ok, _commands} ->
          # Should NOT finish with partial checksum
          flunk("Parser should not finish with incomplete checksum")

        {:error, _reason} ->
          # Also acceptable
          assert true
      end
    end
  end

  describe "RDB parser handles unsupported types" do
    @tag timeout: 30_000
    test "skips streams and preserves surrounding keys, including binary strings", %{
      valkey: valkey
    } do
      # First, create some supported data
      Redix.command!(valkey, ["SET", "supported_string", "this_should_be_replicated"])
      Redix.command!(valkey, ["HSET", "supported_hash", "field1", "value1"])
      Redix.command!(valkey, ["SADD", "supported_set", "member1", "member2"])

      # Then create unsupported types
      issue_unsupported_types_commands(valkey)

      id = "unsupported_types_test_id"
      # Start Veidrodelis
      opts = [
        id: id,
        backend: {:redis, [host: @valkey[:host], port: @valkey[:port]]}
      ]

      {:ok, vdr} = Veidrodelis.start_link(opts)

      assert_within 5000 do
        assert :streaming == Veidrodelis.Redis.get_replication_state(vdr)
      end

      # Verify that supported data was replicated correctly
      assert {:ok, "this_should_be_replicated"} ==
               Veidrodelis.get(id, 0, "supported_string")

      assert {:ok, "value1"} ==
               Veidrodelis.hget(id, 0, "supported_hash", "field1")

      assert {:ok, 2} == Veidrodelis.scard(id, 0, "supported_set")

      assert {:ok, nil} == Veidrodelis.get(id, 0, "test_stream")
      assert {:ok, nil} == Veidrodelis.get(id, 0, "test_stream_cg")

      # HyperLogLogs and bitmaps are stored as ordinary RDB strings.
      for key <- ["test_hll", "test_bitmap"] do
        assert {:ok, Redix.command!(valkey, ["GET", key])} == Veidrodelis.get(id, 0, key)
      end

      Veidrodelis.stop(vdr)
    end
  end

  # Builders for hand-crafted RDB payloads. Checksum 0 disables verification.
  defp rdb(magic, body), do: IO.iodata_to_binary([magic, body, <<255, 0::64>>])
  defp rdb_str(s), do: rdb_len(byte_size(s)) <> s
  defp rdb_len(n) when n < 64, do: <<n>>
  defp rdb_len(n) when n < 16_384, do: <<0x40 ||| n >>> 8, n &&& 0xFF>>
  defp rdb_len(n), do: <<0x80, n::32>>
  defp rdb_set(key, value), do: [<<0>>, rdb_str(key), rdb_str(value)]

  defp listpack(entries) do
    body = IO.iodata_to_binary(Enum.map(entries, &listpack_entry/1))
    <<byte_size(body) + 7::little-32, length(entries)::little-16, body::binary, 255>>
  end

  defp listpack_entry(s) when is_binary(s) and byte_size(s) < 64,
    do: <<0x80 + byte_size(s), s::binary, byte_size(s) + 1>>

  defp listpack_entry(s) when is_binary(s) do
    <<0xF0, byte_size(s)::little-32, s::binary, listpack_backlen(5 + byte_size(s))::binary>>
  end

  defp listpack_entry(i) when is_integer(i) and i in 0..127, do: <<i, 1>>
  defp listpack_entry(i) when is_integer(i), do: <<0xF4, i::little-64, 9>>

  # Mirrors lpEncodeBacklen: the entry size is stored in 7-bit groups.
  defp listpack_backlen(l) when l <= 127, do: <<l>>
  defp listpack_backlen(l) when l < 16_383, do: <<l >>> 7, (l &&& 127) ||| 128>>

  defp listpack_backlen(l) when l < 2_097_151,
    do: <<l >>> 14, (l >>> 7 &&& 127) ||| 128, (l &&& 127) ||| 128>>

  # Feeds the payload one byte at a time to exercise every incomplete-data path.
  defp parse_rdb_bytewise(data) do
    parser = Vdr.RedisStream.RDB.create()

    data
    |> :binary.bin_to_list()
    |> Enum.reduce({:cont, []}, fn
      byte, {:cont, acc} ->
        case Vdr.RedisStream.RDB.data(parser, <<byte>>) do
          {:ok, commands, ^parser} -> {:cont, acc ++ commands}
          {:ok, commands} -> {:done, acc ++ commands}
          {:error, _} = error -> error
        end

      _byte, {:error, _} = error ->
        error
    end)
    |> case do
      {:done, commands} -> {:ok, commands}
      other -> other
    end
  end

  # A stream with one listpack node, one consumer group, one pending entry
  # and one consumer, laid out per stream RDB type.
  defp stream_object(type) do
    v1? = type == 15
    id = <<1::64, 2::64>>

    [
      <<type>>,
      rdb_str("stream_#{type}"),
      [<<1>>, rdb_str(id), rdb_str(String.duplicate("L", 70))],
      List.duplicate(<<5>>, if(v1?, do: 3, else: 8)),
      <<1>>,
      [rdb_str("group"), <<1, 2>>, if(v1?, do: <<>>, else: <<3>>)],
      [<<1>>, id, <<0::64>>, <<1>>],
      [<<1>>, rdb_str("consumer"), <<0::size(if(type == 21, do: 128, else: 64))>>],
      [<<1>>, id]
    ]
  end

  defp parse_rdb(data) do
    parser = Vdr.RedisStream.RDB.create()
    Vdr.RedisStream.RDB.data(parser, data)
  end

  describe "RDB parser opcodes and implementation-specific types" do
    test "rejects newer Redis snapshot versions" do
      assert {:error, "unsupported_redis_rdb_version"} = parse_rdb(rdb("REDIS0013", []))
    end

    test "reports invalid LZF runs and short output" do
      for {compressed, size, error} <- [
            {<<1, ?a>>, 2, "lzf_decompression_failed"},
            {<<32, 0>>, 3, "lzf_decompression_failed"},
            {<<0, ?a, 32, 0>>, 2, "lzf_decompression_failed"},
            {<<0, ?a>>, 2, "lzf_size_mismatch"}
          ] do
        body = [<<0>>, rdb_str("k"), <<0xC3, byte_size(compressed), size>>, compressed]
        assert {:error, ^error} = parse_rdb(rdb("REDIS0012", body))
      end
    end

    test "skips LRU idle time and LFU frequency before a key" do
      body = [
        [<<248, 0x40, 0x10>>, rdb_set("lru", "1")],
        [<<249, 200>>, rdb_set("lfu", "2")]
      ]

      expected = {:ok, [{0, {:set, "lru", "1"}}, {0, {:set, "lfu", "2"}}]}
      assert expected == parse_rdb(rdb("REDIS0012", body))
      assert expected == parse_rdb_bytewise(rdb("REDIS0012", body))
    end

    test "skips every stream encoding, including consumer groups" do
      for type <- [15, 19, 21] do
        data = rdb("REDIS0012", [stream_object(type), rdb_set("after", "1")])
        assert {:ok, [{0, {:set, "after", "1"}}]} == parse_rdb(data)
        assert {:ok, [{0, {:set, "after", "1"}}]} == parse_rdb_bytewise(data)
      end
    end

    test "rejects LZF strings with impossible lengths" do
      # Compressed length 0, and an expansion beyond what LZF can encode.
      for lzf <- [<<0xC3, 0, 5>>, <<0xC3, 2, 0x43, 0xE8, 0, 0>>] do
        body = [<<0>>, rdb_str("k"), lzf]
        assert {:error, "invalid_lzf_length"} == parse_rdb(rdb("REDIS0012", body))
      end
    end

    test "reads listpack back-lengths on both sides of the 2/3 byte boundary" do
      # Entry sizes 16382 and 16383 (encoding + length + data).
      big = [String.duplicate("a", 16_377), String.duplicate("b", 16_378)]
      body = [<<20>>, rdb_str("set"), rdb_str(listpack(big ++ ["next"]))]

      assert {:ok, [{0, {:sadd, "set", members}}]} = parse_rdb(rdb("REDIS0012", body))
      assert big ++ ["next"] == members
    end

    test "skips function libraries, slot info, module AUX data and module values" do
      module_items = [
        <<0x81, 0x1234::64>>,
        [<<2, 5>>, <<1, 7>>, <<3, 1.5::float-32>>, <<4, 2.5::float-64>>],
        [<<5>>, rdb_str("module-string")],
        <<0>>
      ]

      body = [
        [<<245>>, rdb_str("#!lua name=lib")],
        [<<247, 0x81, 0x99::64, 2, 2>>, <<5>>, rdb_str("aux"), <<0>>],
        <<254, 0>>,
        <<244, 1, 2, 0>>,
        rdb_set("before", "1"),
        [<<252, 1_700_000_000_000::little-64>>, <<7>>, rdb_str("module_key"), module_items],
        rdb_set("after", "2")
      ]

      assert {:ok, [{0, {:set, "before", "1"}}, {0, {:set, "after", "2"}}]} ==
               parse_rdb(rdb("REDIS0012", body))
    end

    test "rejects module values with unknown item opcodes" do
      body = [<<7>>, rdb_str("module_key"), <<1, 9>>]
      assert {:error, "invalid_module_opcode"} == parse_rdb(rdb("REDIS0012", body))
    end

    test "decodes Redis hashes with field TTLs" do
      metadata_hash = [
        <<24>>,
        rdb_str("hash_metadata"),
        <<1_700_000_000_000::little-64, 2>>,
        [<<0>>, rdb_str("plain"), rdb_str("a")],
        [<<5>>, rdb_str("expiring"), rdb_str("b")]
      ]

      listpack_hash = [
        <<25>>,
        rdb_str("hash_listpack_ex"),
        <<1_700_000_000_000::little-64>>,
        rdb_str(listpack(["plain", "c", 0, "expiring", "d", 1_700_000_000_000]))
      ]

      assert {:ok,
              [
                {0, {:hmset, "hash_metadata", [{"plain", "a"}, {"expiring", "b"}]}},
                {0, {:hmset, "hash_listpack_ex", [{"plain", "c"}, {"expiring", "d"}]}}
              ]} == parse_rdb(rdb("REDIS0012", [metadata_hash, listpack_hash]))
    end

    test "skips Valkey path hashes" do
      path_hash = [
        <<23>>,
        rdb_str("path_hash"),
        <<2>>,
        [rdb_str("a.b"), <<1>>, rdb_str("f"), rdb_str("v")],
        [rdb_str("a.c"), <<2>>, rdb_str("f1"), rdb_str("v1"), rdb_str("f2"), rdb_str("v2")]
      ]

      assert {:ok, [{0, {:set, "after", "1"}}]} ==
               parse_rdb(rdb("VALKEY081", [path_hash, rdb_set("after", "1")]))
    end

    test "rejects types whose meaning belongs to the other implementation" do
      for {magic, type} <- [
            {"VALKEY080", 24},
            {"VALKEY080", 25},
            {"REDIS0012", 22},
            {"REDIS0012", 23}
          ] do
        assert {:error, "unknown_rdb_type: #{type}"} ==
                 parse_rdb(rdb(magic, [<<type>>, rdb_str("k"), <<0>>]))
      end
    end
  end

  describe "eviction metadata" do
    setup do
      on_exit(fn ->
        {:ok, conn} = Redix.start_link(@valkey)
        Redix.command!(conn, ["CONFIG", "SET", "maxmemory-policy", "noeviction"])
        Redix.stop(conn)
      end)
    end

    # LRU policies store each key's idle time in the RDB, LFU policies its
    # access frequency.
    for policy <- ["allkeys-lru", "allkeys-lfu"] do
      test "does not prevent the snapshot from loading under #{policy}", %{valkey: valkey} do
        Redix.command!(valkey, ["CONFIG", "SET", "maxmemory-policy", unquote(policy)])
        Redix.command!(valkey, ["SET", "evictable", "value"])

        id = "eviction_metadata_test_id"

        {:ok, vdr} =
          Veidrodelis.start_link(
            id: id,
            backend: {:redis, [host: @valkey[:host], port: @valkey[:port]]}
          )

        assert_within 5000 do
          assert :streaming == Veidrodelis.Redis.get_replication_state(vdr)
        end

        assert {:ok, "value"} == Veidrodelis.get(id, 0, "evictable")
        Veidrodelis.stop(vdr)
      end
    end
  end

  describe "function libraries" do
    setup %{valkey: valkey} do
      on_exit(fn ->
        {:ok, conn} = Redix.start_link(@valkey)
        Redix.command!(conn, ["FUNCTION", "FLUSH"])
        Redix.stop(conn)
      end)

      library = """
      #!lua name=vdr_test_lib
      server.register_function('vdr_test_echo', function(keys, args) return args[1] end)
      """

      Redix.command!(valkey, ["FUNCTION", "LOAD", "REPLACE", library])
      :ok
    end

    test "do not prevent the snapshot from loading", %{valkey: valkey} do
      Redix.command!(valkey, ["SET", "key_with_functions", "value"])

      id = "function_libraries_test_id"

      {:ok, vdr} =
        Veidrodelis.start_link(
          id: id,
          backend: {:redis, [host: @valkey[:host], port: @valkey[:port]]}
        )

      assert_within 5000 do
        assert :streaming == Veidrodelis.Redis.get_replication_state(vdr)
      end

      assert {:ok, "value"} == Veidrodelis.get(id, 0, "key_with_functions")
      Veidrodelis.stop(vdr)
    end
  end
end
