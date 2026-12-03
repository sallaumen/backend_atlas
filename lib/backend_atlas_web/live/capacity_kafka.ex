defmodule BackendAtlasWeb.CapacityKafka do
  @moduledoc "Relaciona o atraso das partições, seus líderes e os leitores do grupo."
  use Phoenix.Component

  alias BackendAtlasWeb.{CapacityKafkaFleet, CapacityWiring}

  attr :view, :map, required: true
  attr :target, :any, default: nil

  # Um frame enfileirado antes de carregar o modelo de replicação ainda
  # descreve a experiência de RF1. A próxima janela traz os campos completos.
  def map(%{view: view} = assigns) when not is_map_key(view, :min_isr) do
    partitions =
      Enum.map(view.kafka_partitions, fn p ->
        Map.merge(p, %{
          replicas: [p.broker],
          replica_ends: %{p.broker => p.offset + p.backlog},
          isr: [p.broker],
          leader: p.broker,
          writable: true,
          window_writable: true,
          rejected: 0
        })
      end)

    kafka =
      Enum.find(view.rows, &(&1.id == :kafka))
      |> Map.merge(%{rejected: 0, total_rejected: 0, admitted: length(view.window_ids)})

    current =
      Map.merge(view, %{
        min_isr: 1,
        replication_factor: 1,
        offline_brokers: [],
        kafka_partitions: partitions,
        kafka_brokers: Enum.map(view.kafka_brokers, &Map.put(&1, :online, true)),
        rows: Enum.map(view.rows, fn row -> if row.id == :kafka, do: kafka, else: row end)
      })

    map(assign(assigns, :view, current))
  end

  def map(assigns) do
    view = assigns.view
    partitions = view.kafka_partitions
    by_worker = Enum.group_by(partitions, & &1.worker)
    last_work = Enum.group_by(partitions, &Map.get(&1, :window_worker), & &1.consumed)

    readers =
      for id <- 1..view.workers do
        assigned = Map.get(by_worker, id, [])

        reader = %{
          id: id,
          partitions: Enum.map(assigned, & &1.id),
          consumed: Enum.sum(Map.get(last_work, id, [])),
          readable: Enum.count(assigned, & &1.leader),
          backlog: Enum.sum_by(assigned, & &1.backlog)
        }

        Map.put(reader, :state, reader_state(reader, view))
      end

    assigns =
      assign(assigns,
        assigned: min(view.partitions, view.workers),
        by_broker: Enum.group_by(partitions, & &1.broker),
        by_partition:
          view.window_ids
          |> Enum.filter(&Enum.at(partitions, &1.partition).window_writable)
          |> Enum.group_by(& &1.partition),
        editable: view.offline_brokers == [],
        total_lag: Enum.sum_by(partitions, & &1.backlog),
        readers: readers
      )

    ~H"""
    <section id="cap-kafka-map" class="cap-kafka topo-map" aria-labelledby="cap-kafka-title">
      <header class="cap-subheading topo-heading">
        <h2 id="cap-kafka-title">Mapa do grupo Kafka</h2>
        <span>{@view.brokers} brokers hospedam {@view.partitions} partições. {@view.workers} leitores dividem o trabalho do grupo.</span>
      </header>
      <div class="topo-plan">
        <div class="topo-controls">
          <.choice
            id="cap-partitions"
            name="partitions"
            label="Partições do tópico"
            value={@view.partitions}
            options={Enum.map(1..6, &{&1, &1})}
            target={@target}
          />
          <.choice
            id="cap-brokers"
            name="brokers"
            label="Brokers"
            disabled={!@editable}
            value={@view.brokers}
            options={Enum.map(1..3, &{&1, &1})}
            target={@target}
          />
          <.choice
            id="cap-replication"
            name="replication_factor"
            label="Réplicas por partição"
            value={@view.replication_factor}
            options={Enum.map(1..@view.brokers, &{&1, &1})}
            disabled={!@editable}
            target={@target}
          />
          <.choice
            id="cap-min-isr"
            name="min_isr"
            label="ISR mínimo de escrita"
            value={@view.min_isr}
            options={Enum.map(1..@view.replication_factor, &{&1, &1})}
            target={@target}
          />
          <.choice
            id="cap-routing"
            name="routing"
            label="Distribuição das chaves"
            value={@view.routing}
            options={[{:balanced, "Balanceada"}, {:hot, "Concentrada em P0"}]}
            target={@target}
          />
          <small :if={!@editable} class="kf-locked">Religue os brokers para redistribuir as cópias.</small>
        </div>
        <CapacityWiring.diagram view={@view} readers={@readers} />
      </div>
      <BackendAtlasWeb.KafkaBandwidth.panel view={@view} target={@target} />
      <CapacityKafkaFleet.fleet view={@view} target={@target} />
      <BackendAtlasWeb.KafkaCopyGrid.grid room={@view} target={@target} />
      <div class="topo-layout">
        <div class="topo-log">
          <div class="topo-head">
            <h3>Logs por partição</h3>
            <span><b id="cap-group-lag">{@total_lag}</b> IDs pendentes no grupo</span>
          </div>
          <div class="topo-columns" aria-hidden="true">
            <span>Rota</span><span>Atraso</span>
            <div><span>Entraram /s</span><span>Lidos /s</span><span>Próx. offset</span></div>
            <span>Últimas entradas</span>
          </div>
          <article
            :for={broker <- @view.kafka_brokers}
            id={"cap-broker-#{broker.id}"}
            class="cap-broker topo-broker"
            data-online={to_string(broker.online)}
            tabindex="-1"
          >
            <header class="topo-broker-line">
              <h4>Broker {broker.id}<small :if={!broker.online}> · desligado</small></h4>
              <span><b data-reading="backlog">{broker.backlog}</b> pendentes sob liderança</span>
              <CapacityKafkaFleet.toggle
                broker={broker}
                id={"cap-map-toggle-#{broker.id}"}
                target={@target}
                in_map
              />
            </header>
            <BackendAtlasWeb.KafkaIncidentLog.broker_note
              broker={broker.id}
              events={Map.get(@view, :kafka_incidents, [])}
            />
            <p :if={Map.get(@by_broker, broker.id, []) == []} class="topo-empty">
              Nenhuma partição líder neste broker.
            </p>
            <ol :if={Map.get(@by_broker, broker.id, []) != []} class="topo-partitions">
              <li
                :for={part <- Map.fetch!(@by_broker, broker.id)}
                id={"cap-partition-#{part.id}"}
                class="cap-partition topo-part"
                data-leader={part.leader || "none"}
                tabindex="-1"
              >
                <div class="topo-route">
                  <strong>P{part.id}</strong><span aria-hidden="true">→</span>
                  <a
                    href={"#cap-reader-#{part.worker}"}
                    aria-label={"L#{part.worker} · Ir para o leitor #{part.worker}"}
                  >L{part.worker}</a>
                </div>
                <div class="topo-lag">
                  <span><b data-reading="backlog">{part.backlog}</b><span class="topo-lag-unit"> em atraso</span></span>
                  <div class="topo-track" aria-hidden="true">
                    <i style={"width: #{100 * part.backlog / max(1, @total_lag)}%"}></i>
                  </div>
                </div>
                <dl class="topo-counters">
                  <div>
                    <dt>Entraram /s</dt><dd data-reading="arrived">{part.arrived}</dd>
                  </div>
                  <div>
                    <dt>Lidos /s</dt><dd data-reading="consumed">{part.consumed}</dd>
                    <small :if={
                      part.consumed > 0 && Map.get(part, :window_worker) not in [nil, part.worker]
                    }>
                      por L{part.window_worker}
                    </small>
                  </div>
                  <div>
                    <dt>Próx. offset</dt><dd data-reading="offset">{part.offset}</dd>
                  </div>
                </dl>
                <div class="topo-ids">
                  <span>Últimas entradas</span>
                  <span :if={Map.get(@by_partition, part.id, []) == []}>—</span>
                  <code
                    :for={event <- Enum.take(Map.get(@by_partition, part.id, []), -2)}
                    id={"cap-arrival-#{event.id}"}
                  >{event.label}</code>
                </div>
                <CapacityKafkaFleet.replicas part={part} view={@view} />
              </li>
            </ol>
          </article>
        </div>
        <aside class="topo-readers" aria-labelledby="cap-readers-title">
          <div class="topo-head">
            <h3 id="cap-readers-title">Leitores do grupo</h3>
            <span>{@assigned}/{@view.workers} com partição</span>
          </div>
          <ol>
            <li
              :for={reader <- @readers}
              id={"cap-reader-#{reader.id}"}
              class="topo-worker"
              tabindex="-1"
            >
              <div class="topo-worker-row">
                <strong>L{reader.id}</strong>
                <span class="topo-status" data-state={reader.state}>{reader_label(reader.state)}</span>
              </div>
              <p class="topo-owned">
                <a
                  :for={part <- reader.partitions}
                  href={"#cap-partition-#{part}"}
                  aria-label={"P#{part} · Ir para a partição #{part}"}
                >P{part}</a>
              </p>
              <p class="topo-work">
                <b data-reading="consumed">{reader.consumed}</b> lidos no último segundo
              </p>
            </li>
          </ol>
        </aside>
      </div>
      <p class="cap-note topo-note">
        Cada barra mostra a fração do atraso do grupo naquela partição. Trocar o número de partições compara tópicos que receberam as mesmas tentativas desde o início. Cada leitor reparte sua cota entre as partições disponíveis que lhe foram atribuídas.
      </p>
    </section>
    """
  end

  defp reader_state(_, %{online: false}), do: :offline
  defp reader_state(%{partitions: []}, _), do: :unassigned
  defp reader_state(%{readable: 0}, _), do: :unavailable
  defp reader_state(_, %{consumer_rate: 0}), do: :zero
  defp reader_state(%{backlog: n}, _) when n > 0, do: :pending
  defp reader_state(_, _), do: :clear

  defp reader_label(:unavailable), do: "Sem líder acessível"
  defp reader_label(:offline), do: "Desconectado"
  defp reader_label(:unassigned), do: "Sem partição"
  defp reader_label(:zero), do: "Cota em zero"
  defp reader_label(:pending), do: "Trabalho pendente"
  defp reader_label(:clear), do: "Em dia"

  attr :id, :string, required: true
  attr :name, :string, required: true
  attr :label, :string, required: true
  attr :value, :any, required: true
  attr :options, :list, required: true
  attr :disabled, :boolean, default: false
  attr :target, :any, default: nil

  defp choice(assigns) do
    ~H"""
    <form class="cap-field" phx-change="capacity:configure" phx-target={@target}>
      <label for={@id}>{@label}</label>
      <select id={@id} name={@name} disabled={@disabled}>
        <option :for={{value, label} <- @options} value={value} selected={@value == value}>
          {label}
        </option>
      </select>
    </form>
    """
  end
end
