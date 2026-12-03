defmodule BackendAtlasWeb.Studio do
  @moduledoc false
  use Phoenix.Component

  import BackendAtlasWeb.LabIcons
  alias BackendAtlasWeb.LabNavigation

  attr :tab, :atom, required: true

  def bar(assigns) do
    assigns = assign(assigns, :sections, LabNavigation.sections())

    ~H"""
    <header class="studio-header">
      <div class="studio-header-inner">
        <.link class="wordmark" href="/" aria-label="Backend Atlas home" lang="en">
          <span class="atlas-mark" aria-hidden="true"><.icon name={:atlas} size={26} /></span>
          <span>Backend <b>Atlas</b></span>
        </.link>
        <nav class="studio-nav" aria-label="Messaging labs" lang="en">
          <.link
            :for={{key, icon, label, url} <- @sections}
            navigate={if !local_tab?(@tab, key), do: url}
            patch={if local_tab?(@tab, key), do: url}
            aria-label={label}
            aria-current={
              if key == @tab or (key == :bench and @tab in [:timeline, :protocols]), do: "page"
            }
          >
            <.icon name={icon} size={17} />
            <span class="nav-full">{label}</span><span class="nav-short">{short_label(key)}</span>
          </.link>
        </nav>
        <a class="studio-handbook" href="/caderno.html" lang="en" hreflang="pt-BR">
          <.icon name={:book} size={17} /> Handbook
        </a>
      </div>
    </header>
    """
  end

  defp local_tab?(from, to), do: LabNavigation.detail?(from) and LabNavigation.detail?(to)

  defp short_label(:capacity), do: "Throughput"
  defp short_label(:overview), do: "Failures"
  defp short_label(:distribution), do: "Distribution"
  defp short_label(:bench), do: "A/B"
  defp short_label(:brokers), do: "Brokers"
  defp short_label(:guide), do: "Guide"

  attr :id, :string, required: true
  attr :running, :boolean, required: true
  attr :replay, :boolean, default: false
  attr :event, :string, default: "play"
  attr :start_label, :string, required: true
  attr :pause_label, :string, required: true
  attr :rest, :global

  def playback(assigns) do
    ~H"""
    <button
      type="button"
      class="transport-key"
      id={@id}
      phx-click={@event}
      aria-pressed={to_string(@running)}
      {@rest}
    >
      <span class="transport-key-glyph" aria-hidden="true">
        <svg width="21" height="21" viewBox="0 0 24 24" fill="currentColor">
          <path :if={@running} d="M5 4h5v16H5zM14 4h5v16h-5z" />
          <path
            :if={!@running and !@replay}
            d="M6 3.9a.9.9 0 0 1 1.4-.75l13 8.1a.9.9 0 0 1 0 1.5l-13 8.1A.9.9 0 0 1 6 20.1Z"
          />
          <path
            :if={!@running and @replay}
            d="M3 4v7h7L7.5 8.5a6 6 0 1 1-1.1 6.2L4 15.6A8.6 8.6 0 1 0 5.7 6.7Z"
          />
        </svg>
      </span>
      <span>{if @running, do: @pause_label, else: @start_label}</span>
    </button>
    """
  end

  def command_groups(entries) do
    by_group = Enum.group_by(entries, fn {key, _label} -> command_group(key) end)

    for group <- ["Processamento", "Conexão e tempo", "Políticas", "Quarentena"],
        buttons = Map.get(by_group, group),
        do: {group, buttons}
  end

  defp command_group(key) when key in [:receive, :effect, :ack, :fail], do: "Processamento"

  defp command_group(key) when key in [:connect, :disconnect, :tick, :expire],
    do: "Conexão e tempo"

  defp command_group(key) when key in [:enable_dlq, :disable_dlq, :redrive], do: "Quarentena"
  defp command_group(_key), do: "Políticas"

  attr :v, :map, required: true

  def history(assigns) do
    ~H"""
    <div :if={@v.total > 0} class={["history-dock", @v.position < @v.total && "reviewing"]}>
      <form phx-change="seek" class="history-seek">
        <label for="history-seek"><.icon name={:timeline} size={15} /> Rever ações</label>
        <input
          id="history-seek"
          type="range"
          min="0"
          max={@v.total}
          step="1"
          name="position"
          value={@v.position}
          aria-valuetext={"Ação #{@v.position} de #{@v.total}"}
          style={"--range-fill: #{100 * @v.position / max(@v.total, 1)}%"}
        />
        <output for="history-seek">{@v.position} / {@v.total}</output>
      </form>
      <button
        :if={@v.position < @v.total}
        id="latest"
        type="button"
        class="inline-link"
        phx-click="latest"
      >
        Ir ao fim <.icon name={:right} size={14} />
      </button>
      <span :if={@v.position < @v.total} class="review-hint">Executar um comando manual ou mudar a política de um serviço aqui substitui as ações seguintes.</span>
    </div>
    """
  end
end
