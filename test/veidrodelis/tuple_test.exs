defmodule Vdr.TupleTest do
  use ExUnit.Case, async: true
  alias Vdr.Tuple, as: T
  doctest Vdr.Tuple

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

  test "rejects malformed or incomplete fields and nested tuples" do
    for bytes <- [<<0>>, <<1>>, <<1, 0, 0>>, <<1, 0, 1>>, <<5>>, <<1, 0, 255>>, <<2>>] do
      assert_raise ArgumentError, fn -> T.unpack(bytes) end
    end

    assert_raise ArgumentError, fn -> T.pack({123}) end
  end
end
