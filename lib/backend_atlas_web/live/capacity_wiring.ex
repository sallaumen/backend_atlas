defmodule BackendAtlasWeb.CapacityWiring do
  @moduledoc "Desenha a atribuição atual entre líderes, partições e leitores do grupo Kafka."
  use Phoenix.Component

  attr :view, :map, required: true
  attr :readers, :list, required: true

  def diagram(assigns) do
    view = assigns.view

    routes =
      Enum.map(view.kafka_partitions, fn part ->
        partition_y = center(part.id, view.partitions)
        broker_y = center(part.broker - 1, view.brokers)
        reader_y = center(part.worker - 1, view.workers)

        %{
          partition: part,
          top: partition_y,
          leader_path: "M21 #{broker_y} C30 #{broker_y} 30 #{partition_y} 39 #{partition_y}",
          reader_path: "M61 #{partition_y} C70 #{partition_y} 70 #{reader_y} 79 #{reader_y}"
        }
      end)

    height = max(view.partitions, max(view.workers, view.brokers)) * 44
    assigns = assign(assigns, routes: routes, height: height)

    ~H"""
    <figure
      class="wiring"
      aria-label="Atribuição atual das partições. Selecione um nó para abrir os detalhes."
    >
      <div class="wiring-head">
        <span>Brokers</span><span>Partição · pendências</span><span>Leitor</span>
      </div>
      <div class="wiring-body" style={"height: #{@height}px"}>
        <div
          :for={route <- @routes}
          class="wiring-route"
          data-readable={to_string(!is_nil(route.partition.leader))}
        >
          <svg viewBox="0 0 100 100" preserveAspectRatio="none" aria-hidden="true" focusable="false">
            <path
              :if={route.partition.leader}
              class="wiring-from"
              d={route.leader_path}
              vector-effect="non-scaling-stroke"
            />
            <path class="wiring-to" d={route.reader_path} vector-effect="non-scaling-stroke" />
          </svg>
          <a
            class="wiring-node wiring-part"
            style={"top: #{route.top}%"}
            href={"#cap-partition-#{route.partition.id}"}
            aria-label={"P#{route.partition.id} · #{route.partition.backlog} pendentes"}
            aria-description={
              if route.partition.leader,
                do:
                  "Líder B#{route.partition.leader}, leitor L#{route.partition.worker}. Abrir contadores.",
                else: "Sem líder. Nenhuma leitura é possível. Abrir contadores."
            }
          >
            <strong>P{route.partition.id}</strong> · <span>{route.partition.backlog}</span>
          </a>
        </div>
        <a
          :for={broker <- @view.kafka_brokers}
          class="wiring-node wiring-broker"
          data-online={to_string(broker.online)}
          style={"top: #{center(broker.id - 1, @view.brokers)}%"}
          href={"#cap-broker-#{broker.id}"}
          aria-label={"Ver detalhes do broker #{broker.id}"}
        >
          <span :if={!broker.online} aria-hidden="true">×</span> Broker <b>{broker.id}</b>
        </a>
        <a
          :for={reader <- @readers}
          class="wiring-node wiring-reader"
          data-idle={to_string(reader.state in [:offline, :unassigned, :zero])}
          style={"top: #{center(reader.id - 1, @view.workers)}%"}
          href={"#cap-reader-#{reader.id}"}
          aria-description={"Ver leitor #{reader.id}, #{length(reader.partitions)} partições atribuídas"}
        >
          L{reader.id}
        </a>
      </div>
    </figure>
    """
  end

  defp center(index, count), do: 100 * (index + 0.5) / count
end
