Application.ensure_all_started(:veidrodelis)
ExUnit.start(exclude: [:slow, :fuzz])
Logger.configure(level: :error)
