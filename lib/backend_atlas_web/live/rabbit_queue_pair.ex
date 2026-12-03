defmodule BackendAtlasWeb.RabbitQueuePair do
  @moduledoc "Duas filas com declarações distintas, sob os mesmos nós e a mesma carga."
  use Phoenix.Component
  alias BackendAtlas.Capacity.RabbitLab.QueuePair
  alias BackendAtlas.Messaging.State

  attr :pair, :map, required: true
  attr :target, :any, required: true

  def panel(assigns) do
    assigns = assign(assigns, rows: QueuePair.rows(assigns.pair))

    ~H"""
    <header class="rb-title">
      <div>
        <p>RabbitMQ · filas duráveis</p>
        <h2 id="rb-title">Classic e quorum sob falha</h2>
        <p>
          Duas filas já declaradas recebem as mesmas ofertas. A classic tem uma cópia em N1. A quorum replica entre três membros.
        </p>
      </div>
    </header>
    <div class="rq-switchboard">
      <div>
        <strong>Nós do cluster</strong><small>Desligue um nó para comparar as filas.</small>
      </div>
      <.nodes online={@pair.nodes} target={@target} />
      <span class="rq-source">Desde t+{@pair.since} · <b id="rq-offered">{@pair.offered}</b>
      ofertas a cada fila</span>
    </div>
    <section
      :for={row <- @rows}
      class="rq-queue"
      id={"rq-#{row.type}"}
      data-serving={to_string(row.serving)}
      aria-labelledby={"rq-title-#{row.type}"}
    >
      <div class="rq-identity">
        <h3 id={"rq-title-#{row.type}"}>
          {if row.type == :classic, do: "Fila classic", else: "Fila quorum"}
        </h3>
        <span class="rq-health" id={"rq-health-#{row.type}-#{row.leader || 0}-#{row.serving}"}><i aria-hidden="true"></i>{health(
          row
        )}</span>
      </div>
      <div class="rq-members" aria-label="Localização das cópias da fila">
        <div
          :for={copy <- row.copies}
          data-member={to_string(copy.member)}
          data-online={to_string(copy.online)}
          id={"rq-#{row.type}-node-#{copy.id}"}
          class="rq-node"
        >
          <b>N{copy.id}<em :if={!copy.online}> · fora</em></b><span>{role(copy.role)}</span>
          <small
            :if={copy.member}
            id={"rq-write-#{row.type}-#{copy.id}-#{copy.last || 0}"}
            class="rq-write"
          >{if copy.last,
            do: "Até #{State.label(copy.last)}",
            else: "Sem gravações"}</small>
          <span :if={copy.behind && copy.behind > 0} class="rq-lag" data-rq-lag={copy.behind}>
            {copy.behind} {if copy.behind == 1, do: "gravação atrás", else: "gravações atrás"}
          </span>
        </div>
      </div>
      <dl class="rq-counts" aria-label="Publicação e consumo da fila">
        <div>
          <dt>À espera no produtor</dt><dd data-rq="waiting">{row.in_publisher}</dd>
        </div>
        <div>
          <dt>Confirms ao produtor</dt><dd data-rq="confirms">{row.confirms}</dd>
        </div>
        <div>
          <dt>Pendentes na fila</dt><dd data-rq="queued">{row.in_queue}</dd>
        </div>
        <div>
          <dt>ACKs do consumidor</dt><dd data-rq="acks">{row.acks}</dd>
        </div>
      </dl>
    </section>
    <p class="rq-explanation">
      O confirm indica que a fila aceitou a publicação persistente. O ACK do consumidor encerra o trabalho de uma entrega.
    </p>
    <details
      class="rb-contract rq-contract"
      phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")}
    >
      <summary>Condições da comparação e documentação</summary>
      <p>
        As duas filas já estão declaradas. A classic conserva sua única cópia em N1. A quorum tem três membros e precisa de dois para confirmar. “Até M…” identifica a última publicação que o disco acompanhou, inclusive depois do consumo.
      </p>
      <p>
        Cada canal da aplicação guarda as ofertas enquanto sua fila está indisponível. Os nós voltam com os mesmos discos. A contagem de gravações em atraso compara o nó com o último commit da fila. O ensaio escolhe um dos membros mais atualizados para liderar e comprime a sincronização na próxima janela com maioria.
      </p>
      <p>
        As duas filas recebem a soma das cotas dos leitores conectados. O handler termina e envia o ACK na mesma janela desta comparação. Em Canais e ACK, o efeito aparece antes da confirmação, e o prefetch limita as entregas pendentes por leitor.
      </p>
      <nav aria-label="Fontes oficiais da comparação de filas">
        <a href="https://www.rabbitmq.com/docs/classic-queues" target="_blank" rel="noreferrer">Classic queues ↗</a>
        <a
          href="https://www.rabbitmq.com/docs/quorum-queues#leader-election"
          target="_blank"
          rel="noreferrer"
        >Quorum e eleição ↗</a>
        <a href="https://www.rabbitmq.com/docs/confirms" target="_blank" rel="noreferrer">ACKs e confirms ↗</a>
      </nav>
    </details>
    """
  end

  attr :online, :any, required: true
  attr :target, :any, required: true

  def nodes(assigns) do
    ~H"""
    <div class="rb-replicas" role="group" aria-label="Disponibilidade dos nós do cluster">
      <button
        :for={id <- 1..3}
        type="button"
        id={"rb-replica-#{id}"}
        phx-click="replica"
        phx-target={@target}
        phx-value-id={id}
        aria-pressed={to_string(MapSet.member?(@online, id))}
        aria-label={"Nó N#{id} disponível"}
        title={"#{if MapSet.member?(@online, id), do: "Desligar", else: "Restaurar"} N#{id}"}
      >
        <i aria-hidden="true" class="rq-node-light"></i>N{id}
      </button>
    </div>
    """
  end

  defp health(%{type: :classic, serving: true}), do: "Disponível em N1"
  defp health(%{type: :classic}), do: "Host N1 indisponível"
  defp health(%{serving: true, leader: id}), do: "Líder N#{id} · com maioria"
  defp health(_), do: "Sem maioria"
  defp role(:host), do: "Host único"
  defp role(:leader), do: "Líder"
  defp role(:member), do: "Réplica"
  defp role(:none), do: "Sem cópia"
end
