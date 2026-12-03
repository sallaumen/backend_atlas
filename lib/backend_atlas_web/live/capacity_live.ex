defmodule BackendAtlasWeb.CapacityLive do
  @moduledoc "Sala de vazão e monitor do caderno, ambos participantes da mesma fonte por aba."
  use BackendAtlasWeb, :live_view
  alias BackendAtlas.Capacity.{Recipes, Room}
  alias BackendAtlas.Lab.Catalog
  alias BackendAtlasWeb.{CapacityPanel, ServiceBench, Studio}

  @impl true
  def mount(_params, _session, socket),
    do: {:ok, assign(socket, page_title: "Capacidade de consumo · Backend Atlas")}

  @impl true
  def handle_params(params, _uri, socket) do
    profile =
      Enum.find(
        Catalog.profiles(),
        Catalog.profile(:kafka),
        &(to_string(&1.id) == params["servico"])
      )

    mode = if params["historico"] == "variacao", do: :change, else: :total

    lens = if params["leitura"] == "protocolos", do: :protocols, else: :reference
    service = if lens == :protocols, do: :all, else: profile.id

    {:noreply,
     socket
     |> maybe_launch(params, profile.id)
     |> ServiceBench.open(if(socket.assigns.live_action == :capacity, do: service))
     |> assign(selected: profile.id, history_mode: mode, lens: lens)}
  end

  defp maybe_launch(
         %{assigns: %{live_action: :capacity, capacity_room: pid}} = socket,
         %{"ensaio" => slug},
         service
       )
       when is_pid(pid) do
    case Recipes.lookup(service, slug) do
      nil ->
        socket

      recipe ->
        view = Room.control(pid, {:recipe, recipe.id})

        socket
        |> assign(capacity: view, capacity_running: view.running)
        |> push_patch(
          to: "/labs/mensageria/capacidade?servico=#{service}##{recipe.anchor}",
          replace: true
        )
    end
  end

  defp maybe_launch(socket, _params, _profile), do: socket

  @impl true
  def render(assigns) do
    assigns = assign_new(assigns, :history_mode, fn -> :total end)

    ~H"""
    <%= if @live_action == :monitor do %>
      <div id="atlas-embedded-monitor" class="embedded-monitor">
        <CapacityPanel.panel view={@capacity} running={@capacity_running} expanded={false} embedded />
      </div>
    <% else %>
      <div class="studio">
        <a class="skip-link" href="#capacity-workspace">Ir para o conteúdo</a>
        <Studio.bar tab={:capacity} />
        <main id="capacity-workspace" class="studio-main" tabindex="-1">
          <CapacityPanel.panel
            view={@capacity}
            running={@capacity_running}
            expanded={true}
            room_pid={@capacity_room}
            profile={@selected}
            history_mode={@history_mode}
            lens={@lens}
          />
        </main>
      </div>
    <% end %>
    """
  end

  @impl true
  def handle_info({kind, _view}, socket) when kind in [:traffic_window, :traffic_settings],
    do: {:noreply, socket}
end
