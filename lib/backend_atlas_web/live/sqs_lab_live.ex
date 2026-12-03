defmodule BackendAtlasWeb.SqsLabLive do
  @moduledoc "Inspeção de recibos e visibilidade de um ID em uma assinatura SNS para SQS."
  use Phoenix.LiveComponent
  alias BackendAtlas.Capacity.{Room, SqsLab}
  alias BackendAtlas.Messaging.State

  @fields %{
    "visibility" => {:visibility, [1, 2, 4, 8]},
    "work" => {:work, [1, 2, 4, 8]},
    "max_receives" => {:max_receives, [2, 3, 5]}
  }
  @fifo_choices %{
    "one" => {:select, :one},
    "two" => {:select, :two},
    "arm" => {:arm, true},
    "cancel" => {:arm, false}
  }
  @choices %{
    "renew" => {:heartbeat, true},
    "stop-renew" => {:heartbeat, false},
    "healthy" => {:handler, :healthy},
    "broken" => {:handler, :broken},
    "allowed" => {:subscription, :allowed},
    "denied" => {:subscription, :denied}
  }

  @impl true
  def update(%{room: room} = assigns, socket) do
    lab = Map.get(room[:studies] || %{}, :sqs) || SqsLab.new(room)
    {:ok, socket |> assign(assigns) |> assign(:lab, lab)}
  end

  @impl true
  def handle_event("setting", %{"_target" => [field]} = params, socket) do
    with {key, values} <- @fields[field],
         raw when is_binary(raw) <- params[field],
         {value, ""} <- Integer.parse(raw),
         true <- value in values do
      Room.study(socket.assigns.room_pid, :sqs, {key, value})
    end

    {:noreply, socket}
  end

  def handle_event("mode", %{"choice" => value}, socket) when is_map_key(@choices, value) do
    :ok = Room.study(socket.assigns.room_pid, :sqs, @choices[value])
    {:noreply, socket}
  end

  def handle_event("fifo", %{"choice" => choice}, socket)
      when is_map_key(@fifo_choices, choice) do
    :ok = Room.study(socket.assigns.room_pid, :sqs, {:fifo, @fifo_choices[choice]})
    {:noreply, socket}
  end

  def handle_event(_, _, socket), do: {:noreply, socket}

  @impl true
  def render(assigns) do
    ~H"""
    <div id={@id}>
      <section id="sqs-standard" class="service-lab" aria-labelledby="sqs-title">
        <header class="sl-heading">
          <div>
            <h2 id="sqs-title">Quem ainda pode excluir a mensagem?</h2>
            <p>
              SNS entrega uma cópia à fila Standard. Cada leitura dessa cópia abre um prazo de visibilidade e gera um novo recibo.
            </p>
          </div>
          <div class="sqs-profile-links"><span class="sl-mark">SNS → SQS Standard</span>
            <a href="#sqs-fifo">Ver grupos FIFO ↓</a></div>
        </header>
        <div class="sl-grid">
          <section class="sl-instrument" aria-label="Percurso na fila">
            <header>
              <h3>Recibos em voo</h3><strong id="sqs-sample">{if @lab.sample,
                do: State.label(@lab.sample),
                else: "Aguardando ID"}</strong>
            </header>
            <div class="sl-path" aria-label="Estado atual">
              <span>SNS</span><b aria-hidden="true">→</b><span>Fila Standard</span><b aria-hidden="true">→</b><strong id="sqs-status">{status(
                @lab.status
              )}</strong>
            </div>
            <dl class="sl-readings">
              <div>
                <dt>Recepções do ID</dt><dd id="sqs-receives">{@lab.receives}</dd>
              </div>
              <div>
                <dt>Efeitos no destino</dt><dd id="sqs-effects">{@lab.effects}</dd>
              </div>
              <div>
                <dt>Exclusões válidas</dt><dd id="sqs-deletes">{@lab.deletes}</dd>
              </div>
            </dl>
            <p :if={@lab.lease_until} class="sl-caption">
              O recibo R{@lab.receives} vence em <b>{max(0, @lab.lease_until - @lab.second)} s</b>.
            </p>
            <ul :if={@lab.receipts != []} class="sl-list">
              <li :for={r <- @lab.receipts}>L{r.worker} · recibo R{r.number}
                <span>termina em {max(0, r.due - @lab.second)} s</span></li>
            </ul>
            <BackendAtlasWeb.SqsReceipts.timeline
              attempts={Map.get(@lab, :attempts, [])}
              now={@lab.second}
            />
            <details phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")} id="sqs-log">
              <summary>Histórico de recibos</summary>
              <ol class="sl-log">
                <li :for={e <- @lab.recent}>
                  <time>t+{e.second}</time>
                  <span>{State.label(e.id)} · {event(e.event)}<small :if={e.receipt > 0}> · R{e.receipt}</small></span>
                </li>
              </ol><p :if={@lab.recent == []}>O histórico começa na próxima publicação.</p>
            </details>
          </section>
          <section class="sl-controls" aria-labelledby="sqs-race">
            <h3 id="sqs-race">Provoque uma reentrega</h3>
            <form phx-change="setting" phx-target={@myself}>
              <label :for={
                {key, label, values, unit} <- [
                  {:visibility, "Visibilidade", [1, 2, 4, 8], " s"},
                  {:work, "Duração de um handler", [1, 2, 4, 8], " s"},
                  {:max_receives, "Recepções antes da DLQ", [2, 3, 5], ""}
                ]
              }>
                <span>{label}</span>
                <select id={"sqs-#{key}"} name={key}><option
                  :for={n <- values}
                  value={n}
                  selected={n == Map.fetch!(@lab, key)}
                >
                  {n}{unit}
                </option></select>
              </label>
            </form>
            <p>
              Com dois leitores, ponha o handler em 4 s e a visibilidade em 2 s. Observe quando R2 aparece e se R1 ainda consegue excluir a cópia.
            </p>
            <div class="sqs-heartbeat">
              <button
                id="sqs-heartbeat"
                type="button"
                phx-click="mode"
                phx-target={@myself}
                phx-value-choice={
                  if Map.get(@lab, :heartbeat, false), do: "stop-renew", else: "renew"
                }
                aria-pressed={to_string(Map.get(@lab, :heartbeat, false) == true)}
              >Renovar visibilidade durante o trabalho</button>
              <small>O cliente verifica a cada segundo. Com prazo de pelo menos 2 s, estende o recibo válido antes de vencer se o handler precisar de mais tempo.</small>
            </div>
            <button
              id="sqs-handler"
              type="button"
              phx-click="mode"
              phx-target={@myself}
              phx-value-choice={if @lab.handler == :healthy, do: "broken", else: "healthy"}
              aria-pressed={to_string(@lab.handler == :broken)}
            >
              {if @lab.handler == :healthy, do: "Fazer o handler falhar", else: "Reparar o handler"}
            </button>
          </section>
        </div>
        <details
          phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")}
          id="sqs-redrive"
          class="sl-details"
        >
          <summary>
            Duas DLQs em pontos diferentes <span>Permissão de entrega e falha de processamento</span>
          </summary>
          <div class="sl-grid">
            <div>
              <h3>DLQ da assinatura SNS · <b id="sqs-sns-dlq">{@lab.sns_dlq}</b></h3>
              <p>
                A política da fila pode negar a entrega do SNS. Aqui a assinatura tem uma DLQ configurada para esse erro permanente. A cópia sai antes de chegar ao primeiro leitor.
              </p>
              <button
                id="sqs-policy"
                type="button"
                phx-click="mode"
                phx-value-choice={if @lab.subscription == :allowed, do: "denied", else: "allowed"}
                phx-target={@myself}
                aria-pressed={to_string(@lab.subscription == :denied)}
              >
                {if @lab.subscription == :allowed,
                  do: "Negar entregas do SNS",
                  else: "Restaurar permissão SNS"}
              </button>
            </div>
            <div>
              <h3>DLQ da fila SQS · <b id="sqs-queue-dlq">{@lab.sqs_dlq}</b></h3>
              <p>
                A fila recebeu o ID. Se terminar o número permitido de recepções sem exclusão, a próxima tentativa de leitura encaminha a cópia para sua DLQ.
              </p>
            </div>
          </div>
        </details>
        <details phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")} class="sl-details">
          <summary>Como ler este ensaio</summary>
          <p>
            A sonda escolhe o primeiro ID de um lote, espera todos os seus handlers terminarem e mantém o desfecho visível por 3 s. Há até dois handlers. A pausa congela o relógio. Diminuir o número de leitores encerra a vaga depois do trabalho em andamento. Desconectar encerra os handlers imediatamente e a cópia volta a ficar visível quando o prazo vence. Os contadores das duas DLQs acumulam as amostras desta bancada.
          </p>
          <p>
            Os tempos configurados valem para novos recibos. No empate, o handler conclui antes do vencimento. Recibos antigos deixam de excluir nesta simulação. A AWS admite que um pedido com recibo antigo tenha sucesso sem excluir a mensagem. Uma fila Standard também pode duplicar por outras causas. O efeito aqui permite repetições.
          </p>
          <p class="sl-sources">
            <a href="https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html">Visibilidade</a>
            <a href="https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_DeleteMessage.html">DeleteMessage</a>
            <a href="https://docs.aws.amazon.com/sns/latest/dg/sns-dead-letter-queues.html">DLQ do SNS</a>
            <a href="https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html">DLQ do SQS</a>
          </p>
        </details>
      </section>
      <BackendAtlasWeb.SqsFifoPanel.panel lab={SqsLab.fifo(@lab)} room={@room} target={@myself} />
    </div>
    """
  end

  defp status(s),
    do:
      %{
        waiting: "Aguardando publicação",
        visible: "Disponível",
        inflight: "Invisível",
        deleted: "Excluída",
        sqs_dlq: "DLQ da fila",
        sns_dlq: "DLQ da assinatura"
      }[s]

  defp event(e),
    do:
      %{
        enqueue: "Entrada na fila",
        receive: "Leitura com recibo",
        expire: "Visibilidade expirou",
        extend: "ChangeMessageVisibility estendeu o prazo",
        stale: "Efeito aplicado com recibo vencido",
        deleted: "Efeito aplicado e cópia excluída",
        handler_failed: "Handler falhou antes do efeito",
        sqs_dlq: "Encaminhada à DLQ da fila",
        sns_dlq: "Negada na assinatura · cópia na DLQ do SNS",
        disconnect: "Conexão dos handlers interrompida"
      }[e]
end
