defmodule BackendAtlasWeb.LabBench do
  @moduledoc false
  use Phoenix.Component

  alias BackendAtlasWeb.LaneInstrument

  attr :lane, :map, required: true
  attr :side, :atom, required: true
  attr :profiles, :list, required: true
  attr :animate, :boolean, default: true

  attr :policy_control, :boolean, default: false

  def bench(assigns) do
    ~H"""
    <.live_component
      module={LaneInstrument}
      id={"instrument-#{@side}"}
      lane={@lane}
      side={@side}
      profiles={@profiles}
      animate={@animate}
      policy_control={@policy_control}
    />
    """
  end
end
