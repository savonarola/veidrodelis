defmodule Vdr.TupleTest do
  use ExUnit.Case, async: true
  alias Vdr.Tuple, as: T
  doctest Vdr.Tuple

  test "integer encodings agree at native and arbitrary precision boundaries" do
    sign = Integer.pow(2, 63)
    unsigned = Integer.pow(2, 64)
    values = [-unsigned, -sign - 1, -sign, -sign + 1, sign - 1, sign, unsigned - 1, unsigned]
    packed = Enum.map(values, &T.pack({&1}))
    assert packed == Enum.sort(packed)
    assert T.pack({-sign}) == <<0x0C, 0x7FFF_FFFF_FFFF_FFFF::64>>
    assert T.pack({sign - 1}) == <<0x1C, 0x7FFF_FFFF_FFFF_FFFF::64>>
    assert T.pack({sign}) == <<0x1C, 0x8000_0000_0000_0000::64>>

    for n <- values do
      assert T.unpack(T.pack({n, {n}})) === {n, {n}}
    end
  end

  test "round trips arbitrary binary bytes and nested tuples" do
    for i <- 0..255 do
      term = {"", <<i, 0, 0, 255, i>>, {{}, {<<0>>, {"", <<i>>}}}}
      assert T.unpack(T.pack(term)) == term
    end
  end

  test "matches FoundationDB tuple layer bytes" do
    term = {"", <<"a", 0, 255>>, {{}, "b"}}
    bytes = Base.decode16!("0100016100FFFF0005050001620000")
    assert T.pack(term) == bytes
    assert T.unpack(bytes) == term
  end

  test "orders by elements and distinguishes binary prefixes from tuple prefixes" do
    terms = [
      {},
      {""},
      {"a"},
      {"a", ""},
      {"a", {}},
      {"a", {"a"}},
      {"a", {"a", ""}},
      {"a", {"b"}},
      {"a\0"},
      {"a\0\0"},
      {"aa"},
      {<<255>>},
      {{}},
      {{""}}
    ]

    packed = Enum.map(terms, &T.pack/1)
    assert packed == Enum.sort(packed)

    for term <- terms do
      bounds = T.range(term)

      assert Enum.filter(packed, fn key ->
               case bounds do
                 [min: :unbounded, max: :unbounded] -> true
                 [min: {:included, lo}, max: {:excluded, hi}] -> lo <= key and key < hi
               end
             end) ==
               for(
                 candidate <- terms,
                 List.starts_with?(Tuple.to_list(candidate), Tuple.to_list(term)),
                 do: T.pack(candidate)
               )
    end
  end

  test "FoundationDB scalar encodings and nested nulls" do
    term =
      {nil, "x", {:utf8, "λ\0"}, {nil, false, true}, -257, 0, 256, {:f32, -1.5}, {:f64, 1.5},
       {:uuid, <<42::128>>}, {:versionstamp, <<1::80, 258::16>>}}

    bytes =
      Base.decode16!(
        "0001780002CEBB00FF000500FF26270012FEFE1416010020403FFFFF21BFF8000000000000" <>
          "300000000000000000000000000000002A33000000000000000000010102"
      )

    assert T.pack(term) == bytes
    assert T.unpack(bytes) == term
    assert T.pack({{nil}, nil}) == <<5, 0, 255, 0, 0>>
    assert T.pack({{:f32, -0.0}, {:f64, -0.0}}) == Base.decode16!("207FFFFFFF217FFFFFFFFFFFFFFF")

    assert T.unpack(T.pack({{:f32, :neg_inf}, {:f64, :pos_inf}, {:f32, :nan}})) ==
             {{:f32, :neg_inf}, {:f64, :pos_inf}, {:f32, :nan}}
  end

  test "integer widths preserve order up to 255 bytes" do
    big = Integer.pow(2, 64)

    assert T.pack({-big, -256, -255, -1, 0, 1, 255, 256, big}) ==
             Base.decode16!(
               "0BF6FEFFFFFFFFFFFFFFFF12FEFF130013FE14150115FF1601001D09010000000000000000"
             )

    max = Integer.pow(256, 255) - 1
    values = [-max, -big, -big + 1, -256, -255, -1, 0, 1, 255, 256, big - 1, big, max]
    packed = Enum.map(values, &T.pack({&1}))
    assert Enum.sort(packed) == packed
    assert Enum.map(packed, &T.unpack/1) == Enum.map(values, &{&1})
  end

  test "rejects malformed or incomplete fields and nested tuples" do
    for bytes <- [
          <<255>>,
          <<1>>,
          <<1, 0, 1>>,
          <<5>>,
          <<1, 0, 255>>,
          <<2>>,
          <<2, 255, 0>>,
          <<0x1D, 9>>,
          <<0x0B>>,
          <<0x20, 1>>,
          <<0x21>>,
          <<0x30>>,
          <<0x33>>
        ] do
      assert_raise ArgumentError, fn -> T.unpack(bytes) end
    end

    for value <- [
          1.5,
          :unknown,
          [],
          {:bad, 1},
          {:utf8, <<255>>},
          {:utf8, 1},
          {:f32, 1.0e100},
          {:f64, "1"},
          {:uuid, <<0::120>>},
          {:versionstamp, <<0::104>>},
          Integer.pow(256, 255),
          -Integer.pow(256, 255)
        ] do
      assert_raise ArgumentError, fn -> T.pack({{value}}) end
    end

    assert_raise ArgumentError, fn -> T.pack("bad") end
  end
end
