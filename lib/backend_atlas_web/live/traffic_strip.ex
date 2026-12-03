defmodule BackendAtlasWeb.TrafficStrip do
  @moduledoc "Controles e leituras da fonte que acompanham o estudo em cada página."
  use Phoenix.Component

  alias BackendAtlas.Lab.Catalog
  alias BackendAtlasWeb.{CapacityControls, LabNavigation}
  import BackendAtlasWeb.LabIcons

  attr :view, :map, required: true
  attr :running, :boolean, required: true
  attr :profile, :atom, default: nil
  attr :embedded, :boolean, default: false
  attr :target, :any, default: nil

  def strip(assigns) do
    row = Enum.find(assigns.view.rows, &(&1.id == assigns.profile))
    path = LabNavigation.path(:capacity)
    destination = if row, do: path <> "?servico=#{row.id}", else: path
    assigns = assign(assigns, row: row, destination: destination)

    ~H"""
    <section id="cap-panel" class="cap-strip" aria-label="Controle do tráfego de capacidade">
      <div class="traffic-source">
        <.link
          navigate={if !@embedded, do: @destination}
          href={if @embedded, do: @destination}
          target={@embedded && "_top"}
          class="cap-return"
        >
          <.icon name={:activity} size={18} /> Fonte de tráfego <.icon name={:right} size={13} />
        </.link>
        <span class="traffic-clock"><.icon name={:clock} size={13} />
        <span>t + <b id="cap-second">{@view.second}</b> s</span></span>
      </div>
      <CapacityControls.controls view={@view} running={@running} target={@target} compact />
      <dl class="traffic-readings">
        <div>
          <dt>IDs publicados</dt><dd id="cap-published">{@view.published}</dd>
        </div>
        <%= if @row do %>
          <div class="traffic-delivered">
            <dt>{Catalog.profile(@row.id).short} · concluídos</dt>
            <dd>{@row.consumed}<small>/s</small></dd>
          </div>
          <div data-waiting={to_string(@row.backlog > 0)}>
            <dt>Pendentes</dt><dd>{@row.backlog}</dd>
          </div>
        <% else %>
          <div>
            <dt>Última janela</dt><dd>{length(@view.window_ids)}<small> IDs</small></dd>
          </div>
        <% end %>
        <div :if={@view.arrival_pattern == :burst}>
          <dt>Próxima janela</dt><dd>{@view.next_arrivals}<small> IDs</small></dd>
        </div>
      </dl>
      <p :if={@view[:restarted]} class="traffic-notice" role="status">
        A sala reconectou e a medição recomeçou.
      </p>
    </section>
    """
  end
end
