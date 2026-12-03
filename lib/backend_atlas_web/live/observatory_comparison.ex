defmodule BackendAtlasWeb.ObservatoryComparison do
  @moduledoc "Leitura transversal do mesmo ID, das cópias pendentes e do trabalho observado."
  use Phoenix.Component
  alias BackendAtlasWeb.ObservatoryTrace
  import BackendAtlasWeb.LabIcons

  attr :trace, :map, required: true

  def header(assigns) do
    ~H"""
    <div id="ob-id-tools" class="ob-id-tools">
      <div>
        <strong :if={@trace.label}>{@trace.label}</strong>
        <span :if={@trace.label && @trace.poisoned_at_entry}>Incompatível na entrada</span>
        <span :if={@trace.label && !@trace.poisoned_at_entry}>Entrada sem incompatibilidade</span>
        <span :if={!@trace.label}>Aguardando o primeiro ID admitido.</span>
      </div>
      <button
        :if={@trace.label}
        id="ob-watch-comparison"
        type="button"
        class="ob-trace-next"
        phx-click="command"
        phx-value-action="watch_next"
        disabled={@trace.next}
      >
        {if @trace.next, do: "Aguardando o próximo ID", else: "Acompanhar próximo ID"}<.icon
          name={:arrow}
          size={14}
        />
      </button>
    </div>
    """
  end

  attr :trace, :map, required: true

  def cells(assigns) do
    counts = ObservatoryTrace.counts(assigns.trace)

    measures = [
      {:deliver, "Entregas"},
      {:retry, "Retornos"},
      {:effect, "Efeitos"},
      {:lost, "Perdas"}
    ]

    assigns =
      assign(assigns, counts: counts, measures: measures, last: List.last(assigns.trace.events))

    ~H"""
    <div class="ob-id-stage" data-label="Última etapa">
      <span :if={@last} data-phase={@last.phase}>
        <b>{ObservatoryTrace.phase(@last.phase)}</b>
        <small>t+{@last.tick}<span :if={@last.reader}> · L{@last.reader}</span></small>
      </span>
      <span :if={!@last}>Sem etapas</span>
    </div>
    <div class="ob-id-locations" data-label="Cópias pendentes">
      <span :if={@trace.isolated} class="ob-id-isolated">1 na DLQ</span>
      <span :if={@trace.queued > 0}>{@trace.queued} em espera</span>
      <span :if={@trace.processing > 0}>{@trace.processing} em curso</span>
      <span :if={!@trace.isolated && @trace.queued + @trace.processing == 0} class="ob-id-idle">Nenhuma</span>
    </div>
    <dl
      class="ob-id-measures"
      aria-label={"Trabalho acumulado de #{@trace.label || "ID ainda não admitido"}"}
    >
      <div :for={{key, label} <- @measures}>
        <dt>{label}</dt>
        <dd data-id-count={key}>
          <span :if={@counts.partial} title="Mínimo observado">≥</span>{Map.get(
            @counts.values,
            key,
            0
          )}
        </dd>
      </div>
    </dl>
    """
  end
end
