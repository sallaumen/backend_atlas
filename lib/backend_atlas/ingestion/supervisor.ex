defmodule BackendAtlas.Ingestion.Supervisor do
  @moduledoc "Supervises the PostgreSQL pool and enabled consumers independently of browser sessions."
  use Supervisor
  alias BackendAtlas.Ingestion.Store
  def start_link(_), do: Supervisor.start_link(__MODULE__, [], name: __MODULE__)

  @impl true
  def init(_) do
    db = Application.fetch_env!(:backend_atlas, :ingestion_database)

    workers = Application.fetch_env!(:backend_atlas, :ingestion_workers)
    Supervisor.init([{Postgrex, Keyword.put(db, :name, Store)} | workers], strategy: :one_for_one)
  end
end
