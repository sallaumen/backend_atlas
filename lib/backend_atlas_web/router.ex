defmodule BackendAtlasWeb.Router do
  @moduledoc "Rotas locais dos laboratórios."
  use Phoenix.Router, helpers: false
  import Phoenix.LiveView.Router

  pipeline :browser do
    plug :accepts, ["html"]
    plug :fetch_query_params
    plug :fetch_session
    plug :fetch_live_flash
    plug :put_root_layout, html: {BackendAtlasWeb.Layouts, :root}
    plug :protect_from_forgery
    plug :put_secure_browser_headers
  end

  scope "/", BackendAtlasWeb do
    pipe_through :browser
    get "/", HomeController, :index

    live "/labs/mensageria/brokers", BrokerLive

    live_session :study_index,
      session: %{"studies" => [BackendAtlasWeb.Studies.RabbitMQ, BackendAtlasWeb.Studies.Kafka]} do
      live "/labs/mensageria/brokers/broadway", StudyIndexLive
    end

    live_session :rabbitmq_study, session: %{"study" => BackendAtlasWeb.Studies.RabbitMQ} do
      live "/labs/mensageria/brokers/broadway/rabbitmq", IngestionLive
    end

    live_session :kafka_study, session: %{"study" => BackendAtlasWeb.Studies.Kafka} do
      live "/labs/mensageria/brokers/broadway/kafka", IngestionLive
    end

    live_session :messaging,
      on_mount: [BackendAtlasWeb.CapacityHook],
      layout: {BackendAtlasWeb.Layouts, :laboratory} do
      live "/labs/mensageria/capacidade", CapacityLive, :capacity
      live "/labs/mensageria/monitor", CapacityLive, :monitor
      live "/labs/mensageria", ObservatoryLive
      live "/labs/mensageria/comparar", LabLive
      live "/labs/mensageria/distribuicao", DistributionLive
    end
  end
end
