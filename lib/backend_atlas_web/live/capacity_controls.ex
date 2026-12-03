defmodule BackendAtlasWeb.CapacityControls do
  @moduledoc false
  use Phoenix.Component

  alias BackendAtlasWeb.Studio

  attr :view, :map, required: true
  attr :running, :boolean, required: true
  attr :compact, :boolean, default: false
  attr :target, :any, default: nil

  def controls(assigns) do
    ~H"""
    <div class={["cap-transport", @compact && "cap-transport-compact"]}>
      <Studio.playback
        id="cap-play"
        event="capacity:play"
        running={@running}
        start_label="Retomar tráfego"
        pause_label="Pausar tráfego"
        phx-target={@target}
      />
      <.rate
        id="cap-producer-rate"
        name="producer_rate"
        label={if @view.arrival_pattern == :burst, do: "Produção média", else: "Produção"}
        unit="eventos/s"
        value={@view.producer_rate}
        target={@target}
      />
      <.rate
        :if={!@compact}
        id="cap-consumer-rate"
        name="consumer_rate"
        label="Consumo por leitor"
        unit="eventos/s"
        value={@view.consumer_rate}
        target={@target}
      />
      <form
        :if={!@compact}
        phx-change="capacity:configure"
        phx-target={@target}
        class="cap-field cap-worker-field"
      >
        <label for="cap-workers">Leitores</label>
        <select id="cap-workers" name="workers">
          <option :for={n <- 1..4} value={n} selected={@view.workers == n}>{n}</option>
        </select>
      </form>
      <div :if={!@compact} class="cap-tools">
        <button id="cap-online" type="button" phx-click="capacity:link" phx-target={@target}>
          {if @view.online, do: "Desconectar leitores", else: "Reconectar leitores"}
        </button>
        <button id="cap-reset" type="button" phx-click="capacity:reset" phx-target={@target}>
          Zerar medição
        </button>
      </div>
    </div>
    """
  end

  attr :view, :map, required: true

  def pattern(assigns) do
    ~H"""
    <div class="cap-pattern">
      <form phx-change="capacity:configure" class="cap-field">
        <label for="cap-arrival-pattern">Ritmo da origem</label>
        <select id="cap-arrival-pattern" name="arrival_pattern">
          <option value="steady" selected={@view.arrival_pattern == :steady}>Constante</option>
          <option value="burst" selected={@view.arrival_pattern == :burst}>Em rajadas</option>
        </select>
      </form>
      <div
        :if={@view.arrival_pattern == :burst}
        class="cap-cycle"
        aria-label="Eventos em quatro segundos do ciclo"
      >
        <span
          :for={{count, phase} <- Enum.with_index(@view.cycle_counts)}
          data-next={to_string(phase == rem(@view.second, 4))}
          title={"Segundo #{phase + 1} do ciclo: #{count} eventos"}
        >
          {count}
        </span>
      </div>
      <span :if={@view.arrival_pattern == :burst} class="cap-next-offer">
        Próximo segundo · <b>{@view.next_arrivals}</b> eventos
      </span>
    </div>
    """
  end

  attr :id, :string, required: true
  attr :name, :string, required: true
  attr :label, :string, required: true
  attr :unit, :string, required: true
  attr :value, :integer, required: true
  attr :target, :any, default: nil

  defp rate(assigns) do
    ~H"""
    <form class="cap-rate" phx-change="capacity:configure" phx-target={@target}>
      <div>
        <label for={@id}>{@label} <small>({@unit})</small></label>
        <output for={@id} id={@id <> "-value"}>{@value}</output>
      </div>
      <input
        type="range"
        id={@id}
        min="0"
        max="100"
        step="1"
        name={@name}
        value={@value}
        aria-valuetext={"#{@value} #{@unit}"}
        style={"--cap-fill: #{@value}%"}
        phx-debounce="70"
      />
      <div aria-hidden="true" class="cap-ruler"><span>0</span><span>50</span><span>100</span></div>
    </form>
    """
  end
end
