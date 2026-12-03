defmodule BackendAtlasWeb.MessageHistory do
  @moduledoc false
  use Phoenix.LiveComponent

  alias BackendAtlas.Lab.MessageTrail
  alias Phoenix.LiveView.JS
  import BackendAtlasWeb.LabIcons

  @preview_length 4

  @impl true
  def mount(socket), do: {:ok, assign(socket, selection: nil, show_all: false)}

  @impl true
  def update(assigns, socket) do
    stages = MessageTrail.for_message(assigns.events, assigns.positions, assigns.message_id)

    {:ok,
     socket
     |> assign(Map.drop(assigns, [:events, :positions]))
     |> assign(stages: stages, earlier: max(0, length(stages) - @preview_length))
     |> select(socket.assigns.selection)}
  end

  @impl true
  def handle_event("select_stage", %{"position" => position}, socket) do
    {:noreply, select(socket, position)}
  end

  def handle_event("toggle_history", _, socket) do
    socket = update(socket, :show_all, &(!&1))
    {:noreply, select(socket, if(socket.assigns.show_all, do: socket.assigns.selection))}
  end

  defp select(socket, position) do
    %{stages: stages, show_all: show_all} = socket.assigns
    visible = if show_all, do: stages, else: Enum.take(stages, -@preview_length)
    selected = Enum.find(visible, &(Integer.to_string(&1.position) == position))
    latest = List.last(visible)

    assign(socket,
      selection: if(selected && selected != latest, do: position),
      selected: selected || latest,
      visible: visible
    )
  end

  @impl true
  def render(assigns) do
    ~H"""
    <section class="message-history" id={@id} aria-labelledby={"#{@id}-heading"}>
      <div :if={@selected} class="history-body">
        <div class="history-heading">
          <h3 id={"#{@id}-heading"}>Trajetória de {@label}</h3>
          <span>{length(@stages)} {if length(@stages) == 1, do: "etapa", else: "etapas"}</span>
        </div>
        <div class="history-columns">
          <div>
            <button
              :if={@earlier > 0}
              class="history-more"
              type="button"
              phx-click="toggle_history"
              phx-target={@myself}
              aria-expanded={to_string(@show_all)}
              aria-controls={"#{@id}-list"}
            >
              <.icon name={:timeline} size={13} />
              {if @show_all, do: "Ver só as últimas", else: earlier_label(@earlier)}
            </button>
            <ol id={"#{@id}-list"} class="history-stages" aria-label={"Etapas de #{@label}"}>
              <li :for={stage <- @visible}>
                <button
                  type="button"
                  phx-click="select_stage"
                  phx-value-position={stage.position}
                  phx-target={@myself}
                  class={["history-stage", attention?(stage.kind) && "stage-alert"]}
                  aria-current={if @selected.position == stage.position, do: "step"}
                  aria-controls={"#{@id}-proof"}
                  aria-label={"Ver ação #{stage.position}, #{stage.label}"}
                >
                  <span class="history-mark" aria-hidden="true"></span>
                  <span>{stage.label}</span>
                  <small>{index(stage.position)}</small>
                </button>
              </li>
            </ol>
          </div>
          <div id={"#{@id}-proof"} class="history-proof" aria-live="polite">
            <div id={"#{@id}-evidence-#{@selected.position}"}>
              <div class="proof-clock">
                <span>Ação {index(@selected.position)}</span>
                <span><.icon name={:clock} size={12} />t+{@selected.time}</span>
              </div>
              <div :for={event <- @selected.events} class="proof-fact">
                <strong>{event.message}</strong>
                <p>{event.detail}</p>
              </div>
              <button
                class="history-revisit"
                type="button"
                phx-click={
                  JS.push("pin",
                    target: @instrument,
                    value: %{record: Integer.to_string(@message_id)}
                  )
                  |> JS.push("seek", value: %{position: Integer.to_string(@selected.position)})
                }
                title={"Rever a ação #{@selected.position} com #{@label} em foco"}
              ><.icon name={:undo} size={13} />Rever na bancada</button>
            </div>
          </div>
        </div>
      </div>
    </section>
    """
  end

  defp earlier_label(1), do: "Ver 1 etapa anterior"
  defp earlier_label(count), do: "Ver #{count} etapas anteriores"

  defp index(n), do: n |> Integer.to_string() |> String.pad_leading(2, "0")

  defp attention?(kind),
    do:
      kind in [
        :missed,
        :expired,
        :warning,
        :failed,
        :disconnect,
        :buffer_lost,
        :dead_letter,
        :duplicate
      ]
end
