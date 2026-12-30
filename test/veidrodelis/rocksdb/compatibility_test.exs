if engine = System.get_env("VDR_TEST_ENGINE") do
  {:ok, _} = Application.ensure_all_started(:veidrodelis)
  IO.puts("Veidrodelis compatibility: #{engine}")

  case engine do
    "memory" ->
      :ok

    "rocksdb" ->
      root =
        Path.join(
          System.tmp_dir!(),
          "vdr-compat-#{Base.url_encode64(:crypto.strong_rand_bytes(12))}"
        )

      File.mkdir!(root)

      Application.put_env(:veidrodelis, :storage_factory, fn ->
        {:rocksdb, path: Path.join(root, Integer.to_string(System.unique_integer([:positive])))}
      end)

      ExUnit.after_suite(fn _ ->
        Application.delete_env(:veidrodelis, :storage_factory)
        File.rm_rf!(root)
      end)
  end

  tests = Path.expand("../..", __DIR__)

  for suite <- ~w(standalone standalone_commands staged_writes lua_commands lua_cursor collection) do
    Code.require_file("veidrodelis/integration/#{suite}_test.exs", tests)
  end
end
