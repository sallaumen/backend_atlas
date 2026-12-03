defmodule BackendAtlasWeb.ExperimentLink do
  @moduledoc "Link para iniciar um roteiro com o mesmo par de serviços em uma sessão independente."
  alias BackendAtlas.Lab.{Catalog, Session}
  alias BackendAtlasWeb.LabNavigation

  def path(scenario, left, right) do
    query = URI.encode_query([{"cenario", scenario}, {"a", left}, {"b", right}])
    LabNavigation.path(:bench) <> "?" <> query
  end

  def session(%{"cenario" => scenario, "a" => left, "b" => right}) do
    with {:ok, scenario} <- match_id(Catalog.scenarios(), scenario),
         {:ok, left} <- match_id(Catalog.profiles(), left),
         {:ok, right} <- match_id(Catalog.profiles(), right) do
      {:ok, %Session{scenario: scenario, left: left, right: right}}
    end
  end

  def session(_params), do: :error

  defp match_id(choices, value) do
    Enum.find_value(choices, :error, fn choice ->
      if Atom.to_string(choice.id) == value, do: {:ok, choice.id}
    end)
  end
end
