import Config

config :backend_atlas, BackendAtlasWeb.Endpoint,
  code_reloader: config_env() == :dev,
  adapter: Bandit.PhoenixAdapter,
  render_errors: [formats: [html: BackendAtlasWeb.ErrorHTML], layout: false],
  pubsub_server: BackendAtlas.PubSub,
  live_view: [signing_salt: "atlas-live-01"],
  check_origin: :conn

config :phoenix, :json_library, Jason
config :logger, level: if(config_env() == :test, do: :warning, else: :info)

config :logger, :default_formatter,
  metadata: [
    :source,
    :batch_size,
    :applied,
    :duplicates,
    :rejected,
    :trigger,
    :duration_ms,
    :attempt,
    :wait_ms,
    :reason,
    :partition,
    :offset,
    :delivery_key
  ]
