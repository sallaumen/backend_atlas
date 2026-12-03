defmodule BackendAtlasWeb.DistributionRoutes do
  @moduledoc "Trajetos e destinos do fan-out e da fila compartilhada."
  use Phoenix.Component
  alias BackendAtlas.Messaging.State
  import BackendAtlasWeb.LabIcons

  def burst_delay(id, first), do: "--delay: #{(id - first) * 70}ms"

  defp route(:a), do: "M0,100 H24 Q37,100 37,86 V65 Q37,49 53,49 H100"
  defp route(:b), do: "M0,100 H24 Q37,100 37,114 V135 Q37,151 53,151 H100"

  defp lane_caption(%{idle: true}), do: "Sem partição atribuída"
  defp lane_caption(lane), do: Enum.join(lane.assigned, " · ")

  attr :lanes, :list, required: true
  attr :source, :boolean, required: true
  attr :first_new, :integer, required: true
  attr :kafka, :boolean, required: true
  attr :published, :integer, required: true

  attr :tracked_sides, :list, default: []

  def lane_cards(assigns) do
    ~H"""
    <div class="dist-lanes">
      <article
        :for={lane <- @lanes}
        id={"dist-lane-#{lane.side}"}
        data-tracked={to_string(lane.side in @tracked_sides)}
        class={["dist-lane", "destination-#{lane.side}", lane.idle && "idle-lane"]}
      >
        <header>
          <span class="dist-port" aria-hidden="true"></span>
          <div>
            <h3>{lane.name}</h3><p :if={@kafka}>
              {lane_caption(lane)}
            </p>
          </div>
          <div class="dist-count">
            <b>{lane.count}</b>
            <span :if={@source}>
              {if lane.count == 1, do: "ID", else: "IDs"}
              <span class="dist-count-qualifier">{if lane.count == 1,
                do: "atribuído",
                else: "atribuídos"}</span>
            </span>
            <span :if={!@source}>{if lane.count == 1, do: "entrega", else: "entregas"}</span>
          </div>
        </header>
        <div :if={@published > 0} class="dist-coverage">
          <meter
            min="0"
            max={@published}
            value={lane.count}
            aria-label={"Fração dos IDs publicados atribuída a #{lane.name}"}
          >{lane.count} / {@published}</meter>
          <span>{round(100 * lane.count / @published)}% dos IDs</span>
        </div>
        <div
          class="dist-ids"
          aria-label={if @source, do: "Últimos IDs atribuídos", else: "Últimos IDs entregues"}
        >
          <span :if={lane.recent == []} class="dist-empty">{if lane.idle,
            do: "Em espera",
            else: "Aguardando publicação"}</span>
          <span :if={lane.count > length(lane.recent)} class="dist-elision">…</span>
          <span
            :for={id <- lane.recent}
            id={"dist-id-#{lane.side}-#{id}"}
            class={["dist-chip", id in lane.arrived && "fresh"]}
            style={if(id in lane.arrived, do: burst_delay(id, @first_new))}
          >{State.label(id)}</span>
        </div>
      </article>
    </div>
    """
  end

  attr :state, :map, required: true
  attr :lanes, :list, required: true
  attr :source, :boolean, required: true
  attr :first_new, :integer, required: true
  attr :topology, :any, required: true

  def map(assigns) do
    ~H"""
    <div class="dist-plot">
      <div class="dist-origin">
        <div class="dist-device"><.icon name={elem(@topology, 0)} size={30} /></div>
        <div class="dist-origin-name">
          <span>Origem</span><h3>{elem(@topology, 1)}</h3>
        </div>
        <div class="dist-out-count">
          <b id="dist-publication-count">{@state.published}</b> {if @state.published == 1,
            do: "publicação",
            else: "publicações"}
        </div>
      </div>
      <div class="dist-harness" aria-hidden="true">
        <svg
          class="dist-wiring"
          viewBox="0 0 100 200"
          preserveAspectRatio="none"
          aria-hidden="true"
        >
          <g
            :for={lane <- @lanes}
            class={["dist-wire", "wire-#{lane.side}", lane.idle && "idle-wire"]}
          >
            <path d={route(lane.side)} class="dist-cable" />
            <path
              :for={id <- lane.arrived}
              id={"transit-#{lane.side}-#{id}"}
              d={route(lane.side)}
              pathLength="100"
              class="dist-transit"
              style={burst_delay(id, @first_new)}
            />
          </g>
        </svg>
        <%= for lane <- @lanes, id <- lane.arrived do %>
          <span
            id={"flight-#{lane.side}-#{id}"}
            class={["dist-flight", "flight-#{lane.side}"]}
            style={burst_delay(id, @first_new)}
          >{State.label(id)}</span>
        <% end %>
      </div>
      <.lane_cards
        lanes={@lanes}
        first_new={@first_new}
        kafka={false}
        source={@source}
        published={@state.published}
      />
    </div>
    """
  end
end
