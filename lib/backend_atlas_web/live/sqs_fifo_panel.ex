defmodule BackendAtlasWeb.SqsFifoPanel do
  @moduledoc "Ordenação por grupo, concorrência e reentrega em uma fila SQS FIFO."
  use Phoenix.Component

  alias BackendAtlas.Capacity.SqsFifo
  alias BackendAtlas.Messaging.State
  alias Phoenix.LiveView.JS

  attr :lab, :map, required: true
  attr :room, :map, required: true
  attr :target, :any, required: true

  def panel(assigns) do
    current = assigns.lab.cases[assigns.lab.selected]

    reports =
      Map.new([:one, :two], &{&1, SqsFifo.cut_report(assigns.lab, &1, assigns.room.published)})

    assigns =
      assign(assigns,
        current: current,
        reports: reports,
        chosen: reports[assigns.lab.selected],
        show_cut: Enum.any?(reports, fn {_, r} -> r.phase != :none end),
        window_workers: Map.get(assigns.lab, :window_workers),
        armed: Enum.any?(assigns.lab.cases, fn {_, c} -> c.armed end)
      )

    ~H"""
    <section id="sqs-fifo" class="service-lab fifo-panel" aria-labelledby="sqs-fifo-title">
      <header class="sl-heading">
        <div>
          <h2 id="sqs-fifo-title">Quem avança quando A para?</h2>
          <p>
            Os dois ensaios rodam ao mesmo tempo. Cada um representa uma fila FIFO. No primeiro, todos os IDs usam A. No segundo, os ímpares usam A e os pares usam B.
          </p>
        </div>
        <span class="sl-mark">SQS FIFO</span>
      </header>

      <div class="fifo-cases" role="group" aria-label="Escolher configuração para inspecionar">
        <button
          :for={{key, title} <- [one: "Uma chave", two: "Duas chaves"]}
          id={"sqs-fifo-#{key}"}
          type="button"
          aria-controls="sqs-fifo-inspection"
          aria-pressed={to_string(@lab.selected == key)}
          phx-click="fifo"
          phx-target={@target}
          phx-value-choice={key}
        >
          <span><strong>{title}</strong><small>{if key == :one, do: "Grupo A", else: "Grupos A e B"}</small></span>
          <span><b data-k="rate">{SqsFifo.rate(@lab.cases[key])}</b><small>excluídas/s</small></span>
        </button>
      </div>

      <div id="sqs-fifo-inspection" data-case={@lab.selected} class="fifo-inspection">
        <div class="fifo-lanes">
          <header>
            <h3>Ordem de entrega</h3>
            <span>{if @lab.selected == :one, do: "Uma chave", else: "Duas chaves"} · t = {@lab.second} s</span>
          </header>
          <p :if={@lab.second > @lab.started} class="fifo-parallel">
            Pico do último segundo · <b id="sqs-fifo-parallel">{@current.parallel}</b>
            <span :if={@window_workers}>de {@window_workers}</span> leitores em paralelo.
          </p>
          <p :if={@lab.second == @lab.started} class="fifo-parallel">
            Aguardando a primeira janela de consumo.
          </p>
          <.lane
            :for={key <- if @lab.selected == :one, do: [:a], else: [:a, :b]}
            group={@current.groups[key]}
            key={key}
            now={@lab.second}
          />
          <p class="fifo-flow-count">
            <b id="sqs-fifo-offered">{@lab.offered}</b>
            recebidas pela fila <span aria-hidden="true">·</span>
            <b id="sqs-fifo-deleted">{SqsFifo.done(@current)}</b>
            excluídas <span aria-hidden="true">·</span>
            <b id="sqs-fifo-pending">{@lab.offered - SqsFifo.done(@current)}</b>
            pendentes
          </p>
        </div>
        <div class="fifo-interruption">
          <h3>Interromper a cabeça de A</h3>
          <p>
            O leitor abandona a próxima mensagem de A antes de excluí-la. O SQS pode oferecê-la de novo depois de {SqsFifo.visibility()} s. O corte vale nos dois ensaios.
          </p>
          <button
            id="sqs-fifo-cut"
            type="button"
            phx-click="fifo"
            phx-target={@target}
            phx-value-choice={if @armed, do: "cancel", else: "arm"}
            aria-pressed={to_string(@armed)}
          >
            {if @armed, do: "Cancelar corte programado", else: "Cortar próxima leitura de A"}
          </button>
          <div
            :if={@show_cut}
            id="sqs-fifo-cut-trace"
            data-id={@chosen.id}
            data-recovered={to_string(@chosen.phase == :recovered)}
          >
            <h4>Cabeça de A em cada ensaio</h4>
            <dl>
              <div
                :for={{mode, title} <- [one: "Uma chave", two: "Duas chaves"]}
                id={"sqs-fifo-target-#{mode}"}
                data-id={@reports[mode].id}
                data-phase={@reports[mode].phase}
              >
                <dt>{title}</dt>
                <dd>
                  <b :if={@reports[mode].id}>{State.label(@reports[mode].id)}</b>
                  <span>{cut_status(@reports[mode])}</span>
                </dd>
              </div>
            </dl>
            <p>
              O pedido de corte é o mesmo. Como os grupos avançam em ritmos diferentes, os IDs na cabeça de A podem divergir.
            </p>
          </div>
        </div>
      </div>

      <details class="sl-details" id="sqs-fifo-scope" phx-mounted={JS.ignore_attributes("open")}>
        <summary>Como a concorrência é calculada</summary>
        <p>
          Cada fila recebe todas as publicações desde t = {@lab.started} s. As duas continuam ativas quando você muda a inspeção. Cada chamada pede uma mensagem. Uma nova recepção do mesmo grupo aguarda a exclusão da cabeça ou o fim de sua visibilidade.
        </p>
        <p>
          Cada leitor dispõe de {@room.consumer_rate} vagas de trabalho por segundo. Uma vaga inclui receber, trabalhar e excluir. A 2/s, cada mensagem ocupa meio segundo virtual de um leitor.
          Com saldo suficiente e leitores conectados, o teto configurado é
          <b>{SqsFifo.ceiling(:one, @room)} IDs/s</b>
          com uma chave e <b>{SqsFifo.ceiling(:two, @room)} IDs/s</b>
          com duas. O simulador alterna os grupos prontos quando há um único leitor.
          A visibilidade usa segundos virtuais inteiros.
        </p>
        <p>
          A AWS também permite receber mensagens em lotes. Esta bancada acompanha ordenação, exclusão e nova leitura do mesmo ID. Publicação direta, sem SNS, com sucesso em cada envio e sem retentativas do produtor, é uma premissa do ensaio.
        </p>
        <p class="sl-sources">
          <a href="https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/FIFO-queues-understanding-logic.html">Entrega nas filas FIFO</a>
          <a href="https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/interleaving-multiple-ordered-message-groups.html">Grupos e paralelismo</a>
          <a href="https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html">Prazo de visibilidade</a>
        </p>
      </details>
    </section>
    """
  end

  defp cut_status(%{phase: :armed}), do: "próxima leitura"
  defp cut_status(%{phase: :future}), do: "previsto, aguardando publicação"

  defp cut_status(%{phase: :cut} = c),
    do: "corte em t = #{c.at} s · nova leitura a partir de t = #{c.until} s"

  defp cut_status(%{phase: :recovered} = c),
    do: "corte em t = #{c.at} s · reentregue e excluído em t = #{c.recovered} s"

  defp cut_status(%{phase: :cancelled}), do: "corte cancelado antes da leitura"
  defp cut_status(%{phase: :none}), do: "aguardando corte"

  attr :group, :map, required: true
  attr :key, :atom, required: true
  attr :now, :integer, required: true

  defp lane(assigns) do
    count = SqsFifo.pending(assigns.group)
    head = SqsFifo.head(assigns.group)
    ids = for n <- 0..(min(3, count) - 1)//1, do: head + n * assigns.group.stride
    assigns = assign(assigns, ids: ids, count: count, name: String.upcase(to_string(assigns.key)))

    ~H"""
    <section
      id={"sqs-fifo-group-#{@key}"}
      class="fifo-lane"
      aria-label={"Grupo #{@name}"}
      data-blocked={to_string(!is_nil(@group.lease) and @now < @group.lease.until)}
      data-head={List.first(@ids)}
      data-deleted={@group.deleted}
      data-redeliveries={@group.redeliveries}
    >
      <div class="fifo-lane-head">
        <h4>Grupo {@name}</h4>
        <span><b>{@group.window}</b> excluídas/s</span>
      </div>
      <ol :if={@ids != []} aria-label="Cabeça primeiro" class="fifo-sequence">
        <li :for={{id, index} <- Enum.with_index(@ids)} data-head={to_string(index == 0)}>
          <small>{if index == 0, do: "Cabeça", else: "A seguir"}</small><b>{State.label(id)}</b>
        </li>
        <li :if={@count > 3} class="fifo-remaining">+{@count - 3} em espera</li>
      </ol>
      <p :if={@ids == []} class="fifo-empty">Sem mensagens pendentes.</p>
      <p :if={@group.lease} class="fifo-blocked">
        {if @now < @group.lease.until,
          do: "Cabeça invisível até t = #{@group.lease.until} s.",
          else: "Cabeça visível, aguardando leitor."}
      </p>
      <dl class="fifo-counts" aria-label={"Contadores acumulados do grupo #{@name}"}>
        <div>
          <dt>Recepções</dt><dd data-k="receives">{@group.attempts}</dd>
        </div>
        <div>
          <dt>Reentregas</dt><dd data-k="redeliveries">{@group.redeliveries}</dd>
        </div>
        <div>
          <dt>Exclusões</dt><dd data-k="deletes">{@group.deleted}</dd>
        </div>
      </dl>
      <p :if={@group.last} class="fifo-last">
        Última exclusão <b>{State.label(@group.last.id)}</b>
        · L{@group.last.reader}, t = {@group.last.second} s.
      </p>
    </section>
    """
  end
end
