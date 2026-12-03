defmodule BackendAtlasWeb.CapacityPanel do
  @moduledoc "Apresenta a mesma simulação em modo de trabalho ou como transporte compacto."
  use Phoenix.Component

  alias BackendAtlasWeb.{
    CapacityControls,
    CapacityInspection,
    CapacityRows,
    ProtocolReading,
    ServiceBench
  }

  import BackendAtlasWeb.LabIcons

  attr :view, :map, required: true
  attr :running, :boolean, required: true
  attr :expanded, :boolean, required: true
  attr :profile, :atom, default: nil
  attr :history_mode, :atom, values: [:total, :change], default: :total
  attr :lens, :atom, default: :reference
  attr :embedded, :boolean, default: false
  attr :room_pid, :any, default: nil
  attr :target, :any, default: nil

  def panel(%{expanded: true} = assigns) do
    assigns =
      assign(assigns,
        row: Enum.find(assigns.view.rows, &(&1.id == assigns.profile)),
        protocols: ProtocolReading.all(assigns.view)
      )

    ~H"""
    <section
      id="cap-panel"
      class="cap-room"
      aria-labelledby="cap-title"
      data-playing={to_string(@running)}
    >
      <header class="studio-heading cap-heading">
        <div>
          <h1 id="cap-title">Capacidade de consumo</h1>
          <p>Compare o que chega, o que os leitores concluem e onde os eventos se acumulam.</p>
        </div>
        <dl class="cap-clock">
          <div>
            <dt>Tempo</dt><dd><b id="cap-second">{@view.second}</b> s</dd>
          </div>
          <div>
            <dt>IDs publicados</dt><dd id="cap-published">{@view.published}</dd>
          </div>
        </dl>
      </header>
      <CapacityControls.controls view={@view} running={@running} target={@target} />
      <p :if={@view[:restarted]} class="cap-note" role="status">
        A sala foi reconectada. Uma nova medição começou no segundo zero.
      </p>
      <div class="cap-experiment">
        <CapacityControls.pattern view={@view} />
        <button
          id="cap-example"
          phx-click="capacity:preset"
          phx-value-id="dez_quatro"
          type="button"
          phx-target={@target}
          title="Iniciar um ensaio com 10 eventos/s, dois leitores de 2/s e duas partições"
        >
          Repetir exemplo 10 → 4 <.icon name={:reset} size={14} />
        </button>
      </div>
      <BackendAtlasWeb.StudyRecipe.prompt profile={@profile} room={@view} />
      <div class="cap-workbench" id="cap-workbench" data-lens={@lens} phx-hook="MatrixFocus">
        <BackendAtlasWeb.CapacityProtocolTable.table
          :if={@lens == :protocols}
          view={@view}
          profile={@profile}
          history={@history_mode}
          protocols={@protocols}
        />
        <CapacityRows.matrix
          :if={@lens == :reference}
          view={@view}
          running={@running}
          profile={@profile}
          mode={@history_mode}
          protocols={@protocols}
        />
        <CapacityInspection.detail view={@view} row={@row} protocol={@protocols[@profile]} />
      </div>
      <BackendAtlasWeb.BenchNavigation.nav service={@profile} history={@history_mode} lens={@lens} />
      <ServiceBench.bench profile={@profile} room={@view} room_pid={@room_pid} target={@target} />
    </section>
    """
  end

  def panel(assigns) do
    ~H"""
    <BackendAtlasWeb.TrafficStrip.strip
      view={@view}
      running={@running}
      profile={@profile}
      embedded={@embedded}
      target={@target}
    />
    """
  end
end
