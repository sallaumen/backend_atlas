defmodule BackendAtlasWeb.LabNavigation do
  @moduledoc "Destinos do módulo de mensageria e links da bancada por aba."
  @root "/labs/mensageria"
  @bench @root <> "/comparar"
  @sections [
    {:capacity, :activity, "Throughput", @root <> "/capacidade"},
    {:overview, :layers, "Failure modes", @root},
    {:distribution, :fork, "Distribution", @root <> "/distribuicao"},
    {:bench, :bench, "A/B bench", @bench},
    {:timeline, :timeline, "Linha do tempo", @bench <> "?tab=timeline"},
    {:brokers, :channel, "Broker labs", @root <> "/brokers/broadway"},
    {:guide, :book, "Service guide", @bench <> "?tab=guide"}
  ]
  @paths Map.new(@sections, fn {id, _icon, _label, path} -> {id, path} end)

  def sections, do: Enum.reject(@sections, fn {id, _, _, _} -> id == :timeline end)
  def path(:protocols), do: @bench <> "?tab=protocolos"
  def path(section), do: Map.fetch!(@paths, section)
  def detail?(tab), do: tab in [:bench, :timeline, :guide, :protocols]

  def tab("protocolos"), do: :protocols
  def tab("timeline"), do: :timeline
  def tab("guide"), do: :guide
  def tab(_), do: :bench

  def legacy(value), do: path(tab(value))
end
