defmodule BackendAtlasWeb.TimelineLive do
  @moduledoc "Histórico pareado com filtros por ID e categoria de evento."
  use Phoenix.LiveComponent
  alias BackendAtlas.Lab.{Catalog, TraceQuery}
  alias BackendAtlas.Messaging.State
  alias Phoenix.LiveView.JS
  import BackendAtlasWeb.LabIcons

  @impl true
  def mount(socket), do: {:ok, assign(socket, message: nil, family: "all", target_focus: nil)}

  @impl true
  def update(assigns, socket) do
    recorded = assigns.v[:recorded_frames] || assigns.v.frames
    ids = TraceQuery.ids(recorded)
    message = if socket.assigns.message in ids, do: socket.assigns.message

    fresh_focus =
      if socket.assigns[:focus_frame] != assigns.focus_frame,
        do: assigns.focus_frame,
        else: socket.assigns.target_focus

    {:ok,
     socket
     |> assign(assigns)
     |> assign(
       recorded: recorded,
       ids: ids,
       choices: TraceQuery.choices(),
       message: message,
       target_focus: fresh_focus
     )
     |> search()}
  end

  @impl true
  def handle_event("filter", %{"message" => raw, "family" => type}, socket) do
    message = Enum.find(socket.assigns.ids, &(to_string(&1) == raw))

    family =
      if Enum.any?(socket.assigns.choices, fn {key, _label} -> key == type end),
        do: type,
        else: "all"

    {:noreply, socket |> assign(message: message, family: family, target_focus: nil) |> search()}
  end

  def handle_event("clear", _, socket),
    do: {:noreply, socket |> assign(message: nil, family: "all", target_focus: nil) |> search()}

  defp search(socket) do
    %{recorded: recorded, v: view, message: id, family: family} = socket.assigns
    frames = TraceQuery.run(recorded, id, family)
    positions = Enum.map(frames, & &1.position)

    assign(socket,
      frames: frames,
      filtered: not is_nil(id) or family != "all",
      previous: positions |> Enum.reverse() |> Enum.find(&(&1 < view.position)),
      next: Enum.find(positions, &(&1 > view.position))
    )
  end

  @impl true
  def render(assigns) do
    ~H"""
    <section id={@id} class="trace-sheet" aria-label="Histórico das duas bancadas">
      <header class="sheet-header">
        <div>
          <span class="control-label">Cenário</span><h2>{@v.title}</h2>
          <p class="trace-count">
            {@v.position} de {@v.total} {if @v.total == 1,
              do: "ação registrada",
              else: "ações registradas"}
          </p>
        </div>
        <button
          :if={@v.total > 0}
          type="button"
          class="btn"
          phx-click="navigate"
          phx-value-tab="bench"
        >Voltar à bancada <.icon name={:right} size={14} /></button>
      </header>
      <BackendAtlasWeb.Studio.history v={@v} />
      <div :if={@v.total > 0} class="trace-filters" aria-label="Filtros do histórico" role="group">
        <form phx-change="filter" phx-target={@myself}>
          <label for="trace-filter-id">
            Mensagem
            <select name="message" id="trace-filter-id">
              <option value="all" selected={is_nil(@message)}>Todos os IDs</option>
              <option :for={id <- @ids} value={id} selected={@message == id}>
                {State.label(id)}
              </option>
            </select>
          </label>
          <label for="trace-filter-family">
            Tipo de evento
            <select name="family" id="trace-filter-family">
              <option value="all" selected={@family == "all"}>Todos os tipos</option>
              <option :for={{value, title} <- @choices} value={value} selected={@family == value}>
                {title}
              </option>
            </select>
          </label>
        </form>
        <button
          type="button"
          id="trace-clear"
          disabled={!@filtered}
          phx-click={JS.push("clear", target: @myself) |> JS.focus(to: "#trace-filter-id")}
        >Limpar filtros</button>
        <div :if={@filtered} class="trace-results">
          <span id="trace-match-count" aria-live={if @playing, do: "off", else: "polite"}>{count_label(
            length(@frames),
            @v.total
          )}</span>
          <.jump :if={@frames != []} id="trace-prev-match" position={@previous} label="Anterior" />
          <.jump :if={@frames != []} id="trace-next-match" position={@next} label="Próxima" />
        </div>
      </div>
      <div :if={@frames != []} class="trace-caption" aria-hidden="true">
        <span>Ação do roteiro</span>
        <span><i class="trace-key trace-key-a">A</i>{Catalog.profile(@v.left.profile).name}</span>
        <span><i class="trace-key trace-key-b">B</i>{Catalog.profile(@v.right.profile).name}</span>
      </div>
      <%= if @frames == [] do %>
        <div class="empty-trace">
          <h3>
            {if @filtered, do: "Nenhuma ação corresponde aos filtros", else: "Nenhuma ação registrada"}
          </h3>
          <p>
            {cond do
              @filtered -> "Troque o ID ou o tipo de evento para ampliar a busca."
              @playing -> "Aguardando a primeira ação do roteiro."
              true -> "Abra o comparador para retomar o roteiro."
            end}
          </p>
          <button
            :if={@v.total == 0}
            type="button"
            class="btn action-key"
            phx-click="navigate"
            phx-value-tab="bench"
          >Abrir comparador <.icon name={:right} size={14} /></button>
        </div>
      <% else %>
        <ol
          class="event-list trace-list"
          reversed
          aria-label="Ações da mais recente para a mais antiga"
        >
          <li
            :for={frame <- Enum.reverse(@frames)}
            id={"trace-action-#{frame.position}"}
            class="trace-row"
            tabindex="-1"
            phx-mounted={@target_focus == frame.position && Phoenix.LiveView.JS.focus()}
            data-current={to_string(frame.position == @v.position)}
          >
            <div class="trace-command">
              <button
                type="button"
                class="trace-target"
                phx-click="seek"
                phx-value-position={frame.position}
                aria-current={if frame.position == @v.position, do: "step"}
                title={"Rever ação #{frame.position}"}
                aria-label={"Rever ação #{frame.position}, #{frame.label}"}
              >
                <span class="trace-index">{frame.position
                |> Integer.to_string()
                |> String.pad_leading(2, "0")}</span>
                <strong>{frame.label}</strong>
              </button>
            </div>
            <div :for={{side, events} <- [a: frame.left, b: frame.right]} class="trace-cell">
              <span class={["mobile-lane", "trace-key-#{side}"]}>{if side == :a, do: "A", else: "B"} · {Catalog.profile(
                if side == :a, do: @v.left.profile, else: @v.right.profile
              ).short}</span>
              <span :if={events == []} class="trace-none">{if @filtered,
                do: "Sem evento neste filtro",
                else: "Sem transição"}</span>
              <details
                :for={{event, index} <- events}
                id={"trace-event-#{frame.position}-#{side}-#{if side == :a, do: @v.left.profile, else: @v.right.profile}-#{index}"}
                phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")}
                class={["trace-event", alert?(event.kind) && "signal-alert"]}
              >
                <summary><i></i><span>{event.message}</span><small>t+{event.time}</small></summary>
                <p>{event.detail}</p>
              </details>
            </div>
          </li>
        </ol>
      <% end %>
    </section>
    """
  end

  attr :position, :integer, default: nil
  attr :label, :string, required: true
  attr :id, :string, required: true

  defp jump(assigns) do
    ~H"""
    <button
      type="button"
      id={@id}
      disabled={!@position}
      aria-label={"#{@label} ação correspondente"}
      phx-click={
        @position &&
          JS.push("seek", value: %{position: to_string(@position)})
          |> JS.focus(to: "#trace-action-#{@position}")
      }
    >{@label}</button>
    """
  end

  defp count_label(1, 1), do: "A única ação corresponde"
  defp count_label(0, 1), do: "A única ação não corresponde"
  defp count_label(1, total), do: "1 de #{total} ações corresponde"
  defp count_label(count, total), do: "#{count} de #{total} ações correspondem"

  defp alert?(kind),
    do: kind in [:redelivery, :expired, :missed, :duplicate, :warning, :failed, :disconnect]
end
