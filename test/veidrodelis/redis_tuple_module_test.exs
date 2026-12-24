defmodule Vdr.RedisTupleModuleTest do
  use ExUnit.Case,
    async: false,
    parameterize: [
      %{backend: :redis, opts: [host: "127.0.0.1", port: 26384]},
      %{backend: :valkey, opts: [host: "127.0.0.1", port: 16384]}
    ]

  use CommandMatchers
  alias Veidrodelis, as: V
  import Redix, only: [command!: 2]

  setup %{opts: opts} do
    {:ok, redis} = Redix.start_link(opts)
    command!(redis, ["FLUSHDB"])
    %{redis: redis}
  end

  test "pack and unpack preserve empty fields, nesting and arbitrary bytes", %{redis: r} do
    assert "" == command!(r, ~w(T.PACK { }))
    assert [] == command!(r, ["T.UNPACK", ""])
    bytes = :binary.list_to_bin(Enum.to_list(0..255))
    packed = command!(r, ["T.PACK", "{", "", "{", bytes, "{", "}", "}", "a", "}"])

    assert packed ==
             <<1, 0, 5, 1, 0, 255, binary_part(bytes, 1, 255)::binary, 0, 5, 0, 0, 1, ?a, 0>>

    assert ["", [^bytes, []], "a"] = command!(r, ["T.UNPACK", packed])
  end

  test "only whole tokens are special and backslash quotes one argument", %{redis: r} do
    literals = ["{", "}", "\\", "{word}", "a\0b"]
    escaped = Enum.flat_map(literals, &["\\", &1])
    key = ["\\", "{"]
    assert "OK" == command!(r, ["T.SET"] ++ key ++ ["{"] ++ escaped ++ ["}"])
    value = command!(r, ["GET", "{"])
    assert value == command!(r, ["T.GET" | key])
    assert literals == command!(r, ["T.UNPACK", value])
    assert "OK" == command!(r, ["T.SET", "raw", "\\", "}"])
    assert "}" == command!(r, ["GET", "raw"])
  end

  test "separate markers match Vdr.Tuple and typed replies can be packed again", %{redis: r} do
    uuid = "550e8400-e29b-41d4-a716-446655440000"
    stamp = "000000000000000100020003"

    args =
      ~w({ user 123 :int -257 :true :false :null { :null :utf8 λ :f32 -1.5 :f64 3.25 } :uuid #{uuid} :versionstamp #{stamp} })

    bytes = command!(r, ["T.PACK" | args])

    assert bytes ==
             Vdr.Tuple.pack(
               {"user", "123", -257, true, false, nil,
                {nil, {:utf8, "λ"}, {:f32, -1.5}, {:f64, 3.25}},
                {:uuid, Base.decode16!(String.replace(uuid, "-", ""), case: :mixed)},
                {:versionstamp, Base.decode16!(stamp)}}
             )

    assert ["user", "123", -257, 1, 0, nil, [nil, "λ", "-1.5", "3.25"], ^uuid, ^stamp] =
             command!(r, ["T.UNPACK", bytes])

    assert ^args = command!(r, ["T.UNPACK", bytes, "TYPED"])
    assert ["{", "}"] = command!(r, ["T.UNPACK", "", "typed"])
    assert {:error, %Redix.Error{}} = Redix.command(r, ["T.UNPACK", bytes, "bad"])
  end

  test "markers are local to tuples and consume literal arguments", %{redis: r} do
    args = ["{", ":bin", ":int", "\\", ":unknown", ":utf8", "}", ":bin", "{", ":bin", "\\", "}"]
    assert "OK" == command!(r, ["T.SET", ":null" | args] ++ ["NX"])
    bytes = command!(r, ["GET", ":null"])
    assert Vdr.Tuple.unpack(bytes) == {":int", ":unknown", {:utf8, "}"}, "{", "\\"}
    typed = command!(r, ["T.UNPACK", bytes, "TYPED"])
    assert bytes == command!(r, ["T.PACK" | typed])
  end

  test "UNPACK decodes strings and old SET values and preserves misses and errors", %{redis: r} do
    assert "OK" == command!(r, ~w(T.SET { user :int 42 } { Alice :int 30 { :null } }))
    assert ["Alice", 30, [nil]] == command!(r, ~w(T.GET { user :int 42 } unpack))
    assert Vdr.Tuple.pack({"Alice", 30, {nil}}) == command!(r, ~w(T.GET { user :int 42 }))
    assert "OK" == command!(r, ~w(T.SET plain raw))

    assert [["Alice", 30, [nil]], nil, "raw"] ==
             command!(r, ~w(T.MGET { user :int 42 } missing plain UNPACK))

    assert ~w({ Alice :int 30 { :null } }) ==
             command!(r, ~w(T.SET { user :int 42 } { } GET UNPACK TYPED))

    assert [] == command!(r, ~w(T.GET { user :int 42 } UNPACK))
    assert nil == command!(r, ~w(T.GET missing UNPACK))

    assert {:error, %Redix.Error{message: "WRONGTYPE" <> _}} =
             Redix.command(r, ~w(T.SMEMBERS plain UNPACK))
  end

  test "UNPACK handles literal option names and native non-tuple arguments", %{redis: r} do
    assert "OK" == command!(r, ~w(T.SET UNPACK UNPACK))
    assert "UNPACK" == command!(r, ~w(T.GET UNPACK))
    assert 1 == command!(r, ~w(T.EXISTS UNPACK))
    assert [nil, "UNPACK"] == command!(r, ["T.MGET", "missing", "\\", "UNPACK"])
    assert 1 == command!(r, ~w(T.HSET h UNPACK { :int 1 }))
    assert [[1]] == command!(r, ~w(T.HMGET h UNPACK UNPACK))
    assert [nil, Vdr.Tuple.pack({1})] == command!(r, ["T.HMGET", "h", "x", "\\", "UNPACK"])
  end

  test "UNPACK decodes hash fields, values and set members", %{redis: r} do
    assert 1 == command!(r, ~w(T.HSET h { field } { :int 7 }))
    assert [7] == command!(r, ~w(T.HGET h { field } UNPACK))
    assert [[7], nil] == command!(r, ~w(T.HMGET h { field } missing UNPACK))
    assert [["field"], [7]] == command!(r, ~w(T.HGETALL h UNPACK))
    assert [["field"]] == command!(r, ~w(T.HKEYS h UNPACK))
    assert [[7]] == command!(r, ~w(T.HVALS h UNPACK))
    assert 2 == command!(r, ~w(T.SADD s { x :int 42 } raw))
    assert Enum.sort(command!(r, ~w(T.SMEMBERS s UNPACK))) == [["x", 42], "raw"]
  end

  test "UNPACK keeps sorted set scores even when they are valid tuple bytes", %{redis: r} do
    assert 2 == command!(r, ~w(T.ZADD z 10 { a } 3000000000000 { b }))
    assert [["a"], ["b"]] == command!(r, ~w(T.ZRANGE z 0 -1 UNPACK))

    assert [["a"], "10", ["b"], "3000000000000"] ==
             command!(r, ~w(T.ZRANGE z 0 -1 WITHSCORES UNPACK))
  end

  test "UNPACK preserves list order and the scalar and counted pop shapes", %{redis: r} do
    assert 4 == command!(r, ~w(T.RPUSH l { a } raw { b } { c }))
    assert ["a"] == command!(r, ~w(T.LINDEX l 0 UNPACK))
    assert [["a"], "raw", ["b"], ["c"]] == command!(r, ~w(T.LRANGE l 0 -1 UNPACK))
    assert ["a"] == command!(r, ~w(T.LPOP l UNPACK))
    assert [["c"], ["b"]] == command!(r, ~w(T.RPOP l 2 UNPACK))
    assert ["raw"] == command!(r, ~w(T.LPOP l 1 UNPACK))
    assert nil == command!(r, ~w(T.RPOP l UNPACK))
  end

  test "integer and floating point boundaries survive typed replies", %{redis: r} do
    max = Integer.pow(256, 255) - 1

    for i <- [-max, -Integer.pow(2, 63), -256, -1, 0, 1, 255, 256, Integer.pow(2, 63) - 1, max] do
      bytes = Vdr.Tuple.pack({i})
      assert bytes == command!(r, ["T.PACK", "{", ":int", Integer.to_string(i), "}"])

      assert [if(abs(i) == max, do: Integer.to_string(i), else: i)] ==
               command!(r, ["T.UNPACK", bytes])

      assert bytes == command!(r, ["T.PACK" | command!(r, ["T.UNPACK", bytes, "TYPED"])])
    end

    for tag <- [:f32, :f64], value <- [-0.0, 0.1, 1.0e-35, :neg_inf, :pos_inf, :nan] do
      bytes = Vdr.Tuple.pack({{tag, value}})
      typed = command!(r, ["T.UNPACK", bytes, "TYPED"])
      assert bytes == command!(r, ["T.PACK" | typed])
    end
  end

  test "UTF-8 validation agrees with Vdr.Tuple at sequence boundaries", %{redis: r} do
    for lead <- [0xC2, 0xDF, 0xE0, 0xE1, 0xED, 0xEF, 0xF0, 0xF1, 0xF4, 0xF5],
        second <- [0x7F, 0x80, 0x8F, 0x90, 0x9F, 0xA0, 0xBF, 0xC0] do
      tail =
        cond do
          lead < 0xE0 -> ""
          lead < 0xF0 -> <<0x80>>
          true -> <<0x80, 0x80>>
        end

      field = <<"a", 0, lead, second, tail::binary, "z">>
      check_utf8(r, field)
    end

    for field <- [
          "",
          "a\0λ🙂",
          <<0x80>>,
          <<0xC0, 0x80>>,
          <<0xC1, 0xBF>>,
          <<0xC2>>,
          <<0xE1, 0x80>>,
          <<0xF0, 0x90, 0x80>>,
          <<0xF0, 0x90, 0x80, 0x7F>>,
          <<255>>
        ] do
      check_utf8(r, field)
    end
  end

  defp check_utf8(r, field) do
    bytes = Vdr.Tuple.pack({field})
    assert bytes == command!(r, ["T.PACK", "{", field, "}"])
    <<1, rest::binary>> = bytes
    tagged = <<2, rest::binary>>

    if String.valid?(field) do
      assert tagged == Vdr.Tuple.pack({{:utf8, field}})
      assert tagged == command!(r, ["T.PACK", "{", ":utf8", field, "}"])
      assert [^field] = command!(r, ["T.UNPACK", tagged])
    else
      assert_raise ArgumentError, fn -> Vdr.Tuple.pack({{:utf8, field}}) end
      assert {:error, %Redix.Error{}} = Redix.command(r, ["T.PACK", "{", ":utf8", field, "}"])
      assert {:error, %Redix.Error{}} = Redix.command(r, ["T.UNPACK", tagged])
    end
  end

  test "invalid markers reject the entire write", %{redis: r} do
    for args <- [
          [":unknown"],
          [":int"],
          [":int", "01"],
          [":int", "1.5"],
          [":int", Integer.to_string(Integer.pow(256, 255))],
          [":f32", "1e100"],
          [":f64", "3\0"],
          [":f64", "3junk"],
          [":utf8", <<0xED, 0xA0, 0x80>>],
          [":uuid", String.duplicate("x", 36)],
          [":versionstamp", String.duplicate("0", 23)]
        ] do
      assert {:error, %Redix.Error{}} =
               Redix.command(r, ["T.SADD", "bad", "first", "{"] ++ args ++ ["}"])
    end

    assert 0 == command!(r, ~w(EXISTS bad))
  end

  test "tuple keys, native options, multiple fields and mixed members", %{redis: r} do
    assert "OK" == command!(r, ~w(t.set { user 123 } { alice london } NX))
    assert nil == command!(r, ~w(T.SET { user 123 } other NX))
    assert command!(r, ~w(T.GET { user 123 })) == command!(r, ~w(T.PACK { alice london }))
    assert 2 == command!(r, ~w(T.HSET orders { alice 1 } { open } { bob 2 } paid))
    assert [<<1, "open", 0>>, "paid"] == command!(r, ~w(T.HMGET orders { alice 1 } { bob 2 }))
    assert 3 == command!(r, ~w(T.SADD users { uk { london alice } } { uk bob } raw))
    assert [1, 0, 1] == command!(r, ~w(T.SMISMEMBER users { uk bob } { uk } raw))
    assert 2 == command!(r, ~w(T.ZADD scores NX 101 { uk bob } 102 { uk alice }))
    assert "101" == command!(r, ~w(T.ZSCORE scores { uk bob }))
    assert 2 == command!(r, ~w(T.RPUSH events { login { alice } } logout))

    assert [command!(r, ~w(T.PACK { login { alice } })), "logout"] ==
             command!(r, ~w(T.LRANGE events 0 -1))
  end

  test "malformed input fails before writes and native errors pass through", %{redis: r} do
    for args <- [["{"], ["}"], ["\\"], ["{", "{", "}"]] do
      assert {:error, %Redix.Error{}} = Redix.command(r, ["T.SADD", "bad", "first" | args])
    end

    assert 0 == command!(r, ~w(EXISTS bad))

    for bytes <- [
          <<255>>,
          <<1>>,
          <<1, 0, 255>>,
          <<5>>,
          <<1, 0, 2>>,
          <<6>>,
          <<0x0B>>,
          <<0x1D, 9>>,
          <<0x21, 1>>,
          <<0x30>>,
          <<0x33>>
        ] do
      assert {:error, %Redix.Error{message: "ERR invalid packed tuple"}} =
               Redix.command(r, ["T.UNPACK", bytes])
    end

    assert {:error, %Redix.Error{}} = Redix.command(r, ~w(T.PACK { a } { b }))
    assert {:error, %Redix.Error{}} = Redix.command(r, ~w(T.SET { a }))
    command!(r, ~w(SET string value))

    assert {:error, %Redix.Error{message: "WRONGTYPE" <> _}} =
             Redix.command(r, ~w(T.SADD string { a }))
  end

  test "the wrapped command checks the caller's key permissions", %{redis: r, opts: opts} do
    command!(r, ~w(ACL SETUSER limited reset on >test +t.set +set ~allowed))
    {:ok, user} = Redix.start_link(opts ++ [username: "limited", password: "test"])
    assert "OK" == command!(user, ~w(T.SET allowed { yes }))

    assert {:error, %Redix.Error{message: message}} =
             Redix.command(user, ~w(T.SET { protected } no))

    assert String.starts_with?(message, ["NOPERM", "ERR acl verification failed"])
    assert nil == command!(r, ~w(T.GET { protected }))
  end

  test "Veidrodelis receives ordinary writes with the packed bytes", %{redis: r, opts: opts} do
    id = :tuple_module_replica
    {:ok, replica} = V.start_link(id: id, backend: {:redis, opts})

    assert_within 5000 do
      assert :streaming == V.Redis.get_replication_state(replica)
    end

    key = <<1, "group", 0>>
    value = <<1, "uk", 0, 5, 1, "alice", 0, 0>>
    command!(r, ~w(T.SET { group } { uk { alice } }))
    command!(r, ~w(T.SADD replica-set { uk { alice } }))
    command!(r, ~w(T.HSET replica-hash { group } { uk { alice } }))
    command!(r, ~w(T.ZADD replica-zset 23 { uk { alice } }))
    command!(r, ~w(T.RPUSH replica-list { uk { alice } }))
    command!(r, ~w(T.SET { user :int 42 } { :utf8 Alice :true :null }))
    typed_key = Vdr.Tuple.pack({"user", 42})
    typed_value = Vdr.Tuple.pack({{:utf8, "Alice"}, true, nil})

    assert_within 5000 do
      assert {:ok, ^value} = V.get(id, 0, key)
      assert {:ok, true} = V.sismember(id, 0, "replica-set", value)
      assert {:ok, ^value} = V.hget(id, 0, "replica-hash", key)
      assert {:ok, 23.0} = V.zscore(id, 0, "replica-zset", value)
      assert {:ok, [^value]} = V.lrange(id, 0, "replica-list", 0, -1)
      assert {:ok, ^typed_value} = V.get(id, 0, typed_key)
    end
  end

  if path = System.get_env("VDR_TUPLE_CODEC") do
    Code.require_file(path)
  end

  if Code.ensure_loaded?(Vdr.Tuple) do
    test "cross-check generated values against Vdr.Tuple", %{redis: r} do
      for i <- 0..255 do
        field = <<0, i, 255, 0>>
        term = {field, {{}, {"", field}}, "tail"}

        packed =
          command!(r, ["T.PACK", "{", field, "{", "{", "}", "{", "", field, "}", "}", "tail", "}"])

        assert packed == Vdr.Tuple.pack(term)
        assert Vdr.Tuple.unpack(packed) == term
      end
    end
  end
end
