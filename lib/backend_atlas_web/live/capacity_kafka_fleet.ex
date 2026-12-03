defmodule BackendAtlasWeb.CapacityKafkaFleet do
  @moduledoc "Controles de disponibilidade e leitura das réplicas do tópico simulado."
  use Phoenix.Component

  attr :view, :map, required: true
  attr :target, :any, default: nil

  def fleet(assigns) do
    view = assigns.view

    assigns =
      assign(assigns,
        kafka: Enum.find(view.rows, &(&1.id == :kafka)),
        online: view.brokers - length(view.offline_brokers),
        writable: Enum.count(view.kafka_partitions, & &1.writable),
        readable: Enum.count(view.kafka_partitions, & &1.leader)
      )

    ~H"""
    <section id="cap-cluster" class="kf-fleet" aria-labelledby="cap-cluster-title">
      <header class="kf-header">
        <h3 id="cap-cluster-title">Disponibilidade do cluster</h3>
        <span><b>{@online}/{@view.brokers}</b> brokers ligados</span>
      </header>
      <ul class="kf-brokers">
        <li :for={b <- @view.kafka_brokers} data-online={to_string(b.online)}>
          <div>
            <strong>Broker {b.id}</strong>
            <span>{if b.online, do: "Ligado", else: "Desligado"}</span>
          </div>
          <.toggle broker={b} target={@target} id={"cap-toggle-broker-#{b.id}"} />
        </li>
      </ul>
      <dl class="kf-readout">
        <div>
          <dt>Partições com líder</dt><dd id="cap-readable">
            {@readable}<small> / {@view.partitions}</small>
          </dd>
        </div>
        <div>
          <dt>Aceitam escrita agora</dt><dd id="cap-writable">
            {@writable}<small> / {@view.partitions}</small>
          </dd>
        </div>
        <div>
          <dt>Aceitos no último segundo</dt><dd id="cap-kafka-admitted">
            {@kafka.admitted}<small> IDs</small>
          </dd>
        </div>
        <div data-alert={to_string(@kafka.rejected > 0)}>
          <dt>Recusados no último segundo</dt><dd id="cap-kafka-rejected">
            {@kafka.rejected}<small> IDs</small>
          </dd>
        </div>
      </dl>
      <BackendAtlasWeb.KafkaIncidentLog.journal events={Map.get(@view, :kafka_incidents, [])} />
      <details
        class="kf-policy"
        id="cap-kafka-policy"
        phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")}
      >
        <summary>Como a eleição e a escrita funcionam</summary>
        <p>
          Cada partição tem um líder. Com um líder, o ISR reúne as réplicas ligadas que alcançaram o fim do log confirmado. Se o líder cair, uma cópia do último ISR conhecido pode assumir. Após um corte total, o controlador aguarda o retorno de uma cópia elegível. Um broker que retorna preserva os dados em disco. Se estiver atrasado, precisa de um líder para copiar o restante no fim de uma janela.
        </p>
        <p>
          O produtor pede <code>acks=all</code>. Toda réplica do ISR confirma a escrita. Se faltarem líder ou ISR mínimo, a tentativa termina como recusada e o ID sai do ensaio Kafka. Os leitores ainda podem consumir o histórico confirmado de uma partição com líder.
        </p>
        <p>
          O ensaio mantém o controlador disponível e usa eleição limpa com ELR desativado. A cópia, a eleição e a mudança de layout têm duração pedagógica. Um novo layout copia os logs com o cluster ligado. Cada tentativa de publicação acontece uma vez.
        </p>
        <p>
          Recusas acumuladas <b>{@kafka.total_rejected}</b>.
          <a href="https://kafka.apache.org/44/design/design/#replication">Replicação no Apache Kafka</a>
          ·
          <a href="https://kafka.apache.org/44/configuration/topic-configs/#topicconfigs_min.insync.replicas">ISR mínimo</a>
        </p>
      </details>
    </section>
    """
  end

  attr :broker, :map, required: true
  attr :id, :string, required: true
  attr :target, :any, default: nil
  attr :in_map, :boolean, default: false

  def toggle(assigns) do
    ~H"""
    <button
      type="button"
      id={@id}
      class="kf-toggle"
      data-online={to_string(@broker.online)}
      phx-click="capacity:broker"
      phx-value-id={@broker.id}
      phx-value-online={to_string(!@broker.online)}
      phx-target={@target}
      aria-label={"#{if @broker.online, do: "Desligar", else: "Religar"} broker #{@broker.id}#{if @in_map, do: " no mapa", else: ""}"}
    >
      {if @broker.online, do: "Desligar", else: "Religar"}
    </button>
    """
  end

  attr :part, :map, required: true
  attr :view, :map, required: true

  def replicas(assigns) do
    ~H"""
    <div class="kf-replicas" aria-label={"Replicação de P#{@part.id}"}>
      <span class="kf-write" data-state={write_state(@part)}>{write_label(@part)}</span>
      <span>ISR <b>{length(@part.isr)}/{length(@part.replicas)}</b></span>
      <ul aria-label={"Réplicas de P#{@part.id}"}>
        <li
          :for={b <- @part.replicas}
          data-role={role(b, @part, @view)}
          title={"Próximo offset do log no broker #{b}: #{@part.replica_ends[b]}"}
        >
          B{b} <span>{role_label(role(b, @part, @view))}</span>
        </li>
      </ul>
      <span :if={@part.rejected > 0} class="kf-refused">{@part.rejected} recusados na janela</span>
    </div>
    """
  end

  defp role(b, %{leader: b}, _view), do: :leader

  defp role(b, part, view) do
    cond do
      b in view.offline_brokers -> :offline
      b in part.isr -> :synced
      is_nil(part.leader) -> :waiting
      true -> :behind
    end
  end

  defp role_label(:leader), do: "líder"
  defp role_label(:synced), do: "em dia"
  defp role_label(:waiting), do: "aguarda líder"
  defp role_label(:behind), do: "atrasado"
  defp role_label(:offline), do: "desligado"

  defp write_state(%{leader: nil}), do: :offline
  defp write_state(%{writable: false}), do: :blocked
  defp write_state(_), do: :ready
  defp write_label(%{leader: nil}), do: "Sem líder"
  defp write_label(%{writable: false}), do: "ISR insuficiente"
  defp write_label(_), do: "Escrita disponível"
end
