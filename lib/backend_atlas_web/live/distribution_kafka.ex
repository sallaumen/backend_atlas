defmodule BackendAtlasWeb.DistributionKafka do
  @moduledoc "Logs, offsets e rotas entre as partições e seus leitores."
  use Phoenix.Component
  alias BackendAtlas.Messaging.State
  import BackendAtlasWeb.LabIcons
  import BackendAtlasWeb.DistributionRoutes, only: [lane_cards: 1, burst_delay: 2]

  attr :state, :map, required: true
  attr :tracked, :map, default: nil
  attr :partitions, :list, required: true
  attr :source, :boolean, required: true
  attr :lanes, :list, required: true
  attr :first_new, :integer, required: true

  def map(assigns) do
    ~H"""
    <div id="kafka-map" class="kafka-map">
      <div class="kafka-topic">
        <span class="kafka-map-label"><.icon name={:partition} size={14} /> Tópico <b>contas</b></span>
        <span><b id="dist-publication-count">{@state.published}</b> {if @state.published == 1,
          do: "registro",
          else: "registros"}</span>
      </div>
      <div class="kafka-plot">
        <div class="kafka-partitions">
          <article
            :for={p <- @partitions}
            class="kafka-partition"
            id={"kafka-partition-#{p.id}"}
            data-tracked={@tracked && @tracked.partition == p.id && "true"}
          >
            <header>
              <b>P{p.id}</b><span>{p.count} {if p.count == 1, do: "registro", else: "registros"}</span>
            </header>
            <p :if={@tracked && @tracked.partition == p.id} class="dist-tracked-note">
              <.icon name={:activity} size={13} /> {State.label(@tracked.id)} · offset {@tracked.offset}
            </p>
            <div class="kafka-slots" aria-label={"Registros recentes da partição #{p.id}"}>
              <span :if={p.count == 0} class="kafka-empty">Log vazio</span>
              <small :if={p.count > 3} aria-label="Registros anteriores">…</small>
              <span
                :for={r <- Enum.take(p.records, -3)}
                id={"kafka-slot-#{p.id}-#{r.id}"}
                class={["kafka-slot", r.id >= @first_new && "slot-fresh"]}
                title={"#{r.key} · partição #{r.partition} · offset #{r.offset}"}
              >
                <b>{State.label(r.id)}</b><small>#{r.offset}</small>
              </span>
            </div>
          </article>
        </div>
        <div class="dist-harness kafka-harness" aria-hidden="true">
          <svg class="dist-wiring" viewBox="0 0 100 100" preserveAspectRatio="none">
            <%= for p <- @partitions, side <- p.sides do %>
              <% route = partition_route(p.id, @state.partition_count, side) %>
              <g class={[
                "dist-wire",
                "wire-#{side}",
                @tracked && @tracked.partition == p.id && "wire-tracked"
              ]}>
                <path d={route} class="dist-cable" />
                <path
                  :for={r <- arrivals(p.records, @first_new)}
                  id={"transit-#{side}-#{r.id}"}
                  d={route}
                  pathLength="100"
                  class="dist-transit"
                  style={burst_delay(r.id, @first_new)}
                />
              </g>
            <% end %>
          </svg>
          <%= for p <- @partitions, side <- p.sides, r <- arrivals(p.records, @first_new) do %>
            <span
              id={"flight-#{side}-#{r.id}"}
              class={["kafka-flight", "flight-#{side}"]}
              style={flight_style(r, @state.partition_count, side, @first_new)}
            >
              {State.label(r.id)}
            </span>
          <% end %>
        </div>
        <.lane_cards
          lanes={@lanes}
          first_new={@first_new}
          kafka={true}
          tracked_sides={if @tracked, do: Enum.at(@partitions, @tracked.partition).sides, else: []}
          source={@source}
          published={@state.published}
        />
      </div>
    </div>
    """
  end

  attr :records, :list, required: true
  attr :partitions, :list, required: true
  attr :source, :boolean, required: true

  def ledger(assigns) do
    ~H"""
    <section
      :if={@records != []}
      id="kafka-ledger"
      class="kafka-ledger"
      aria-label="Registros recentes do produtor"
    >
      <header>
        <h2>Registros do produtor</h2><p>
          Os offsets avançam dentro de cada partição.
        </p>
      </header>
      <table>
        <thead>
          <tr>
            <th scope="col">ID</th><th scope="col">Chave</th><th scope="col">Partição</th><th scope="col">
              Offset
            </th><th scope="col">{if @source, do: "Destino previsto", else: "Quem leu"}</th>
          </tr>
        </thead>
        <tbody>
          <tr :for={r <- Enum.reverse(@records)} id={"kafka-record-#{r.id}"}>
            <th scope="row">
              <button
                :if={@source}
                class="record-pin"
                type="button"
                phx-click={
                  Phoenix.LiveView.JS.push("pin") |> Phoenix.LiveView.JS.focus(to: "#dist-pin-id")
                }
                phx-value-record_id={r.id}
                aria-label={"Acompanhar #{State.label(r.id)}"}
                aria-controls="dist-record-probe"
              >{State.label(r.id)}</button><span :if={!@source}>{State.label(r.id)}</span>
            </th><td class="ledger-key">{r.key}</td><td>
              P{r.partition}
            </td><td>
              {r.offset}
            </td>
            <td>
              {Enum.map_join(
                Enum.at(@partitions, r.partition).sides,
                " + ",
                &(&1 |> Atom.to_string() |> String.upcase())
              )}
            </td>
          </tr>
        </tbody>
      </table>
    </section>
    """
  end

  defp arrivals(records, first), do: Enum.filter(records, &(&1.id >= first))
  defp outlet(partition, count), do: 100 * (partition + 0.5) / count
  defp inlet(:a), do: 25
  defp inlet(:b), do: 75

  defp partition_route(partition, count, side) do
    from = outlet(partition, count)
    to = inlet(side)
    "M0,#{from} C42,#{from} 58,#{to} 100,#{to}"
  end

  defp flight_style(record, count, side, first) do
    burst_delay(record.id, first) <>
      "; --from: #{outlet(record.partition, count)}%; --to: #{inlet(side)}%"
  end
end
