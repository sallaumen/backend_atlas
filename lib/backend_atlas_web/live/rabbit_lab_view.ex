defmodule BackendAtlasWeb.RabbitLabView do
  @moduledoc false
  use Phoenix.Component

  alias BackendAtlas.Capacity.RabbitLab
  import BackendAtlasWeb.LabIcons

  attr :lab, :map, required: true
  attr :reading, :map, required: true
  attr :target, :any, required: true

  def panel(assigns) do
    ~H"""
    <header class="rb-title">
      <div>
        <p>RabbitMQ · AMQP 0-9-1</p>
        <h2 id="rb-title">Entre a entrega e o ACK</h2>
        <p>
          Uma fila quorum, um canal por consumidor. Em cada canal, a entrega chega ao buffer, o handler aplica o efeito e o ACK pode chegar depois.
        </p>
      </div>
      <span class={["rb-health", !@reading.majority && "rb-attention"]} id="rb-majority">
        <i aria-hidden="true"></i>{if @reading.majority, do: "Maioria disponível", else: "Sem maioria"} · {@reading.replica_count}/3
      </span>
    </header>
    <div class="rb-config" id="rb-channel-controls" aria-label="Políticas RabbitMQ">
      <form phx-change="configure" phx-target={@target}>
        <label for="rb-mode">Confirmação do consumidor</label>
        <select id="rb-mode" name="mode">
          <option value="manual" selected={@lab.mode == :manual}>Manual · basic.ack</option>
          <option value="auto" selected={@lab.mode == :auto}>Automática · no-ack</option>
        </select>
      </form>
      <form phx-change="configure" phx-target={@target}>
        <label for="rb-prefetch">Prefetch por consumidor</label>
        <select id="rb-prefetch" name="prefetch" disabled={@lab.mode == :auto}>
          <option :for={n <- RabbitLab.prefetch_limits()} value={n} selected={@lab.prefetch == n}>
            {n}
          </option>
        </select>
      </form>
      <button
        id="rb-hold"
        type="button"
        phx-click="hold"
        phx-target={@target}
        disabled={@lab.mode == :auto}
        aria-pressed={to_string(@lab.hold and @lab.mode == :manual)}
      >
        <.icon name={:pause} size={15} />{if @lab.hold and @lab.mode == :manual,
          do: "Liberar ACKs",
          else: "Reter ACKs"}
      </button>
      <button
        id="rb-dedup"
        type="button"
        phx-click="idempotent"
        phx-target={@target}
        role="switch"
        aria-checked={to_string(@lab.idempotent)}
      >
        <i class="rb-toggle" aria-hidden="true"></i> Efeito idempotente
      </button>
    </div>

    <dl class="rb-stations">
      <div>
        <dt><.icon name={:queue} size={18} /> Prontas na fila</dt>
        <dd id="rb-ready">{@reading.ready}</dd><dd class="rb-station-hint">
          Aguardam entrega pelo broker
        </dd>
      </div>
      <div>
        <dt><.icon name={:consumer} size={18} /> Buffer do cliente</dt>
        <dd id="rb-buffer">{@reading.buffered}</dd><dd class="rb-station-hint">
          Entregues, aguardando o handler
        </dd>
      </div>
      <div class="rb-ack">
        <dt><.icon name={:clock} size={18} /> Sem ACK</dt>
        <dd id="rb-unacked">{@reading.unacked}</dd>
        <dd class="rb-station-hint">
          <b id="rb-after-effect">{@reading.after_effect}</b> já passaram pelo handler
        </dd>
      </div>
      <div class="rb-effect">
        <dt><.icon name={:check} size={18} /> Efeitos aplicados</dt>
        <dd id="rb-effects">{@lab.totals.effects}</dd><dd class="rb-station-hint">
          <b id="rb-duplicates">{@lab.totals.duplicates}</b>
          repetições · <b id="rb-suppressed">{@lab.totals.suppressed}</b>
          suprimidas
        </dd>
      </div>
    </dl>
    <p class="rb-reading">
      <%= if @lab.mode == :manual do %>
        O broker mantém {@reading.unacked} sem ACK. Fechar um canal devolve as suas entregas pendentes à fila.
      <% else %>
        O broker considera a entrega concluída no envio. Um corte pode descartar o que ainda está no buffer local.
      <% end %>
    </p>
    <div class="rb-workspace">
      <BackendAtlasWeb.RabbitReaders.panel reading={@reading} lab={@lab} target={@target} />
      <section class="rb-ledger" aria-labelledby="rb-ledger-title">
        <header>
          <h3 id="rb-ledger-title">Entregas e perdas</h3><span>Acumuladas desde t + {@lab.since} s</span>
        </header>
        <dl>
          <div>
            <dt>Entregas aos consumidores</dt><dd id="rb-delivered">{@lab.totals.delivered}</dd>
          </div>
          <div>
            <dt>Reentregas incluídas</dt><dd id="rb-redelivered">{@lab.totals.redelivered}</dd>
          </div>

          <div>
            <dt>Liquidadas no envio (no-ack)</dt><dd id="rb-auto-settled">
              {@lab.totals.auto_settled}
            </dd>
          </div>
          <div>
            <dt>Descartadas do buffer sem efeito prévio</dt><dd id="rb-lost">
              {@lab.totals.lost_without_effect}
            </dd>
          </div>
        </dl>
      </section>
    </div>

    <BackendAtlasWeb.RabbitMessage.trail trace={@reading.trace} target={@target} />
    <div class="rb-cluster">
      <div>
        <h3>Réplicas da fila</h3><p>
          Dois membros disponíveis sustentam a maioria desta fila de três.
        </p>
      </div>
      <BackendAtlasWeb.RabbitQueuePair.nodes online={@lab.replicas} target={@target} />
      <dl>
        <div>
          <dt>Ofertas no produtor</dt><dd id="rb-offered">{@lab.totals.offered}</dd>
        </div>
        <div>
          <dt>Gravadas na fila</dt><dd id="rb-committed">{@lab.totals.admitted}</dd>
        </div>
        <div>
          <dt>Republicações</dt><dd id="rb-republished">{@reading.publisher.republished}</dd>
        </div>
        <div>
          <dt>Aguardam maioria</dt><dd id="rb-waiting">{@lab.publisher_wait}</dd>
        </div>
      </dl>
    </div>
    <BackendAtlasWeb.RabbitPublisher.experiment
      publisher={@reading.publisher}
      receipts={@reading.publisher_acks}
      acks={@lab.totals.manual_acks}
      target={@target}
    />
    <p :if={@lab.notice} id="rb-notice" class="rb-notice" role="status">{notice(@lab.notice)}</p>
    <details
      id="rb-contract"
      class="rb-contract"
      phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")}
    >
      <summary>Como interpretar este ensaio e conferir o contrato RabbitMQ</summary>
      <p>
        A matriz acima mede a cota ideal de consumo. Aqui a mesma fonte abastece uma fila com crédito por consumidor e fases explícitas. Em cada segundo virtual, confirmações manuais liberam crédito, novas entregas chegam e os handlers processam a sua cota. Com prefetch 1, cada canal deste ensaio consegue fechar até uma entrega por janela.
      </p>
      <p>
        Reduzir o prefetch preserva entregas em voo. Trocar o modo de confirmação reabre os canais sob a nova política. A devolução prioriza as coortes reentregues neste ensaio. A aplicação guarda um registro de efeitos por ID compartilhado pelos consumidores. Com a chave ativa, a verificação e o efeito formam uma operação atômica.
      </p>
      <p>
        O produtor local guarda ofertas enquanto falta maioria e as retoma quando ela volta. A confirmação ao produtor representa o compromisso da fila. Um ACK do consumidor encerra a entrega ao handler. O contador mostra entregas confirmadas, inclusive quando um ACK confirma um lote. Em “Perder o próximo confirm”, a fila grava um envelope e a resposta ao produtor se perde. A republicação usa a mesma chave e gera outro envelope. A comparação Classic × quorum acompanha a eleição lógica. O tempo de escrita em disco, o limite de reentregas e o backpressure TCP ficam fora da escala deste ensaio.
      </p>
      <p>
        Para seguir rejeições e filas de falhas, abra o <a href="/labs/mensageria?servico=rabbitmq">inspetor de falhas RabbitMQ</a>.
      </p>
      <nav aria-label="Documentação RabbitMQ">
        <a
          href="https://www.rabbitmq.com/docs/reliability#data-safety-on-the-publisher-side"
          target="_blank"
          rel="noopener noreferrer"
        >Recuperação do produtor ↗</a>
        <a href="https://www.rabbitmq.com/docs/confirms" target="_blank" rel="noopener noreferrer">ACK e reentrega ↗</a>
        <a
          href="https://www.rabbitmq.com/docs/consumer-prefetch"
          target="_blank"
          rel="noopener noreferrer"
        >Prefetch por consumidor ↗</a>
        <a
          href="https://www.rabbitmq.com/docs/quorum-queues"
          target="_blank"
          rel="noopener noreferrer"
        >Filas quorum ↗</a>
      </nav>
    </details>
    """
  end

  defp notice({:mode, :manual}),
    do:
      "Canais reabertos com ACK manual. Buffers automáticos da configuração anterior foram descartados."

  defp notice({:mode, :auto}),
    do: "Canais reabertos em no-ack. As entregas manuais pendentes voltaram à fila."

  defp notice({:replicas, n}) when n < 2,
    do: "Maioria indisponível. O produtor guarda novas ofertas até a recuperação."

  defp notice({:replicas, _}),
    do: "Maioria disponível. O próximo ciclo pode confirmar ofertas e avançar as entregas."

  defp notice({:connection, id, true, _, _}),
    do: "C#{id} reconectado. As próximas entregas entram na janela seguinte."

  defp notice({:connection, id, false, n, :manual}),
    do: "Canal C#{id} fechado. Entregas devolvidas à fila: #{n}."

  defp notice({:connection, id, false, n, :auto}),
    do: "Canal C#{id} fechado. Cópias descartadas do buffer local: #{n}."
end
