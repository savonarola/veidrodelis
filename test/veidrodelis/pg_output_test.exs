defmodule Vdr.Postgres.PgOutputTest do
  use ExUnit.Case, async: true
  alias Vdr.Postgres.PgOutput

  @relation <<?R, 1::32, "public", 0, "items", 0, ?d, 2::16, 1, "id", 0, 23::32, -1::32, 0,
              "name", 0, 25::32, -1::32>>
  @begin <<?B, 100::64, 0::64, 42::32>>
  @commit <<?C, 0, 100::64, 120::64, 0::64>>
  @state %{
    tables: %{{"public", "items"} => ["id", "name"]},
    relations: %{},
    tx: nil,
    opts: [transaction_limit: 2, transaction_bytes: 4096]
  }

  test "keeps NULL, missing and unchanged values distinct through commit" do
    state = PgOutput.decode(@begin, @state)
    state = PgOutput.decode(@relation, state)

    state =
      PgOutput.decode(
        <<?U, 1::32, ?K, 2::16, ?t, 1::32, "1", ?n, ?N, 2::16, ?t, 1::32, "2", ?u>>,
        state
      )

    state = PgOutput.decode(<<?D, 1::32, ?O, 2::16, ?t, 1::32, "2", ?n>>, state)
    assert {:commit, [change, delete], 120, %{tx: nil}} = PgOutput.decode(@commit, state)
    assert change.old == %{"id" => "1"}
    assert change.new == %{"id" => "2", "name" => :unchanged}
    assert delete.old == %{"id" => "2", "name" => nil}
    assert delete.xid == 42
  end

  test "rejects changed relation columns and oversized transactions" do
    assert_raise MatchError, fn ->
      PgOutput.decode(@relation, %{@state | tables: %{{"public", "items"} => ["id"]}})
    end

    state = PgOutput.decode(@relation, PgOutput.decode(@begin, @state))
    data = <<?T, 1::32, 3, 1::32>>
    once = PgOutput.decode(data, state)
    twice = PgOutput.decode(data, once)
    assert :transaction_limit = catch_exit(PgOutput.decode(data, twice))

    assert :transaction_limit =
             catch_exit(
               PgOutput.decode(data, %{state | opts: [transaction_limit: 2, transaction_bytes: 1]})
             )

    assert {:commit, [%{cascade: true, restart_identity: true}], _, _} =
             PgOutput.decode(@commit, once)
  end

  test "duplicate commits acknowledge only the last applied position" do
    state = Map.merge(PgOutput.decode(@begin, @state), %{info: %{applied_lsn: 140}})
    packet = <<?w, 100::64, 500::64, 0::64, @commit::binary>>

    assert {:noreply, [<<?r, 140::64, 140::64, 140::64, _::64, 0>>], %{tx: nil}} =
             Veidrodelis.Postgres.handle_data(packet, state)
  end
end
