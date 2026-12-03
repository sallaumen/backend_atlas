import Config

port = System.get_env("PORT", "4127") |> String.to_integer()

config :backend_atlas, BackendAtlasWeb.Endpoint,
  http: [ip: {127, 0, 0, 1}, port: port],
  url: [host: "localhost", port: port],
  secret_key_base: :crypto.strong_rand_bytes(64) |> Base.encode64()

workers =
  case System.get_env("ATLAS_BROADWAY", "0") do
    "0" ->
      []

    "rabbitmq" ->
      [BackendAtlas.Ingestion.RabbitMQ.Consumer]

    "kafka" ->
      [BackendAtlas.Ingestion.Kafka.Consumer]

    mode when mode in ["all", "1"] ->
      [BackendAtlas.Ingestion.RabbitMQ.Consumer, BackendAtlas.Ingestion.Kafka.Consumer]

    value ->
      raise ArgumentError, "unknown Broadway mode: #{inspect(value)}"
  end

config :backend_atlas, :ingestion_workers, workers

config :backend_atlas, :ingestion_database,
  hostname: "127.0.0.1",
  port: 55439,
  database: "atlas",
  username: "atlas",
  password: System.get_env("ATLAS_DB_PASSWORD", "atlas-local"),
  pool_size: 6
