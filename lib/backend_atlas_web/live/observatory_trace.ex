defmodule BackendAtlasWeb.ObservatoryTrace do
  @moduledoc "Trilha cronológica do mesmo ID nas cinco linhas de inspeção."
  use Phoenix.Component
  import BackendAtlasWeb.LabIcons

  @phases %{
    publish: "Publicação",
    deliver: "Entrega",
    effect: "Efeito aplicado",
    ack: "Progresso confirmado",
    retry: "Nova tentativa",
    lost: "Perda",
    isolate: "Isolamento",
    offline: "Desconexão",
    online: "Reconexão",
    redrive: "Reenvio",
    failure: "Falha na tentativa",
    retired: "Assinatura retirada",
    delay: "Entrega ou confirmação em espera"
  }

  @labels %{
    publish: "Entrada",
    deliver: "Entrega",
    effect: "Efeito",
    ack: "Confirmação",
    failure: "Falha",
    retry: "Nova tentativa",
    isolate: "DLQ",
    redrive: "Reenvio",
    lost: "Perda",
    delay: "Espera",
    retired: "Retirada"
  }

  attr :trace, :map, required: true
  attr :service, :atom, required: true
  attr :focus, :boolean, default: false
  attr :running, :boolean, required: true
  attr :production, :integer, required: true

  def path(assigns) do
    events = assigns.trace.events

    assigns =
      assign(assigns,
        nodes: milestones(assigns.trace),
        last: List.last(events)
      )

    ~H"""
    <section
      class="ob-trace"
      id={"ob-trace-#{@service}"}
      aria-labelledby={"ob-trace-title-#{@service}"}
    >
      <header class="ob-trace-head">
        <h3
          id={"ob-trace-title-#{@service}"}
          tabindex="-1"
          phx-mounted={@focus && Phoenix.LiveView.JS.focus()}
        >
          Trilha {if @trace.label, do: "de", else: "do próximo"}
          <b :if={@trace.label}>{@trace.label}</b><span :if={!@trace.label}>ID</span>
        </h3>
        <button
          :if={@trace.label}
          type="button"
          class="ob-trace-next"
          id={"ob-watch-#{@service}"}
          phx-click="command"
          phx-value-action="watch_next"
          disabled={@trace.next}
          title="Acompanhar o próximo ID admitido nas cinco linhas"
        >
          {if @trace.next, do: "Aguardando o próximo ID", else: "Acompanhar próximo ID"}
          <.icon name={:arrow} size={13} />
        </button>
      </header>
      <%= if @last do %>
        <div class="ob-trace-origin">
          <span>Mesmo ID nos cinco serviços</span>
          <strong :if={@trace.poisoned_at_entry}>Incompatível na entrada</strong>
        </div>
        <.work trace={@trace} service={@service} />
        <ol
          class="ob-trace-rail"
          aria-label="Etapas registradas em ordem da mais antiga para a mais recente"
        >
          <%= for {event, skipped} <- @nodes do %>
            <li
              :if={skipped > 0}
              class="ob-trace-gap"
              aria-label={"#{skipped} etapas intermediárias"}
            >
              +{skipped}
            </li>
            <li
              id={"ob-trace-#{@service}-#{event.seq}"}
              data-phase={event.phase}
              title={event.detail}
              class={["ob-trace-stop", event.seq == @last.seq && "current"]}
            >
              <span class="ob-trace-tick">t+{event.tick}</span>
              <strong>{label(event.phase)}</strong>
              <span :if={event.reader} class="ob-trace-reader">L{event.reader}</span>
            </li>
          <% end %>
        </ol>
        <div class="ob-trace-latest" data-phase={@last.phase}>
          <span>Última etapa · t+{@last.tick}</span>
          <p>{@last.detail}</p>
        </div>
        <p :if={@trace.isolated} class="ob-trace-recovery">
          Este ID está isolado. Corrija o handler e
          <a href={"#ob-quarantine-#{@service}"}>reencontre a mensagem na DLQ</a>
          para reenviá-la.
        </p>
        <p :if={@trace.queued + @trace.processing > 0} class="ob-trace-where">
          Trabalho deste ID: {@trace.queued} em espera · {@trace.processing} em curso.
        </p>
        <details class="ob-trace-book" phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")}>
          <summary>
            Registro de {@trace.label}
            <span>{@trace.count} {if @trace.count == 1, do: "etapa", else: "etapas"}</span>
          </summary>
          <ol class="ob-trace-log">
            <%= for {event, index} <- Enum.with_index(@trace.events) do %>
              <li :if={index == 1 and @trace.omitted > 0} class="ob-trace-omitted">
                … {@trace.omitted} etapas anteriores saíram da janela de detalhes.
              </li>
              <li>
                <time>t+{event.tick}</time><strong>{phase(event.phase)}<small :if={event.reader}>L{event.reader}</small></strong><span>{event.detail}</span>
              </li>
            <% end %>
          </ol>
        </details>
      <% else %>
        <p class="ob-trace-empty">{awaiting(@running, @production)}</p>
      <% end %>
    </section>
    """
  end

  attr :trace, :map, required: true
  attr :service, :atom, required: true

  defp work(assigns) do
    measures = [
      {:deliver, "Entregas", "Cópias recebidas pelo handler"},
      {:retry, "Retornos à espera", "Cópias recolocadas à disposição para outra tentativa"},
      {:effect, "Efeitos", "Execuções do efeito no destino"},
      {:ack, "Confirmações", "Avanços de progresso deste ID"}
    ]

    assigns = assign(assigns, measures: measures, counts: counts(assigns.trace))

    ~H"""
    <div class="ob-trace-cost">
      <dl aria-label={"Trabalho acumulado de #{@trace.label}"}>
        <div :for={{key, label, help} <- @measures} title={help}>
          <dt>{label}</dt>
          <dd :if={key == :ack && @service == :redis} data-trace-count="ack">Sem ACK</dd>
          <dd :if={key != :ack || @service != :redis} data-trace-count={key}>
            <small :if={@counts.partial}>≥</small>{Map.get(@counts.values, key, 0)}
          </dd>
        </div>
      </dl>
      <p :if={@service in [:mongo, :redis]}>Cada assinatura conta sua própria cópia do ID.</p>
      <p :if={@counts.partial}>
        Esta trilha começou antes da contagem completa. Os valores indicam os mínimos observados.
      </p>
    </div>
    """
  end

  def counts(trace) do
    values =
      Map.get_lazy(trace, :phase_counts, fn -> Enum.frequencies_by(trace.events, & &1.phase) end)

    %{values: values, partial: Enum.sum(Map.values(values)) != trace.count}
  end

  def phase(key), do: Map.fetch!(@phases, key)

  defp milestones(%{events: []}), do: []

  defp milestones(%{events: [first | rest], omitted: omitted}) do
    ranked = [{first, 1} | Enum.with_index(rest, omitted + 2)]
    latest = Enum.reverse(ranked)

    # Mantém a falha e o reenvio à vista mesmo depois de um ACK bem-sucedido.
    fault = Enum.find(latest, fn {e, _} -> e.phase in [:isolate, :lost, :failure] end)
    redrive = Enum.find(latest, fn {e, _} -> e.phase == :redrive end)

    {nodes, _last} =
      ([hd(ranked), hd(latest), fault, redrive] ++ latest)
      |> Enum.reject(&is_nil/1)
      |> Enum.uniq()
      |> Enum.take(6)
      |> Enum.sort_by(&elem(&1, 1))
      |> Enum.map_reduce(0, fn {event, index}, previous ->
        {{event, index - previous - 1}, index}
      end)

    nodes
  end

  defp label(phase), do: Map.fetch!(@labels, phase)

  defp awaiting(false, _production),
    do: "A inspeção acompanha o próximo ID admitido quando o tráfego for retomado."

  defp awaiting(true, 0),
    do: "Produção em zero. Aumente a régua para acompanhar o próximo ID desde sua entrada."

  defp awaiting(true, _production),
    do: "Aguardando a próxima admissão. A trilha começa na entrada deste ID no serviço."
end
