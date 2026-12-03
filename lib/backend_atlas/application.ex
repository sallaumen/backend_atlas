defmodule BackendAtlas.Application do
  @moduledoc "Supervisiona a memória de ensaios por aba, o transporte do LiveView e o servidor local."
  use Application

  @impl true
  def start(_type, _args) do
    Supervisor.start_link(
      [
        {Registry, keys: :unique, name: BackendAtlas.CapacityRegistry},
        {DynamicSupervisor, strategy: :one_for_one, name: BackendAtlas.CapacitySupervisor},
        BackendAtlas.Runtime.RunCache,
        {Task.Supervisor, name: BackendAtlas.BrokerTasks},
        {Phoenix.PubSub, name: BackendAtlas.PubSub}
      ] ++ ingestion_children() ++ [BackendAtlasWeb.Endpoint],
      strategy: :one_for_one,
      name: BackendAtlas.Supervisor
    )
  end

  defp ingestion_children do
    if Application.fetch_env!(:backend_atlas, :ingestion_workers) != [],
      do: [BackendAtlas.Ingestion.Supervisor],
      else: []
  end
end
