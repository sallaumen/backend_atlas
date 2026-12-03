defmodule BackendAtlasWeb.RabbitLabLive do
  @moduledoc "Canais de uma fila quorum, alimentados pelo relógio da aba."
  use Phoenix.LiveComponent

  alias BackendAtlas.Capacity.{RabbitLab, Room}
  alias BackendAtlasWeb.{RabbitDlx, RabbitLabView, RabbitQueuePair}

  @impl true
  def update(%{room: room} = assigns, socket) do
    lab = get_in(room, [:studies, :rabbitmq]) || RabbitLab.new(room)

    {:ok,
     socket
     |> assign(assigns)
     |> assign(:section, Map.get(lab, :section, "channels"))
     |> assign(lab: lab, readout: RabbitLab.view(lab))}
  end

  @impl true
  def handle_event("section", %{"section" => section}, socket)
      when section in ["channels", "queues", "dlx"],
      do: send_command(socket, {:section, section})

  def handle_event("dlx_confirm", _, socket), do: send_command(socket, :dlx_lose_confirm)

  def handle_event("dlx_destination", %{"status" => status}, socket)
      when status in ["available", "unavailable", "unbound"],
      do: send_command(socket, {:dlx_destination, String.to_existing_atom(status)})

  def handle_event("reader_rate", %{"reader" => id, "rate" => ""}, socket)
      when id in ["1", "2", "3", "4"],
      do: send_command(socket, {:reader_rate, String.to_integer(id), :global})

  def handle_event("reader_rate", %{"reader" => id, "rate" => input}, socket)
      when id in ["1", "2", "3", "4"] and is_binary(input) do
    case Integer.parse(input) do
      {rate, ""} when rate in 0..100 ->
        send_command(socket, {:reader_rate, String.to_integer(id), rate})

      _ ->
        {:noreply, socket}
    end
  end

  def handle_event("configure", %{"mode" => "manual"}, socket),
    do: send_command(socket, {:mode, :manual})

  def handle_event("configure", %{"mode" => "auto"}, socket),
    do: send_command(socket, {:mode, :auto})

  def handle_event("configure", %{"prefetch" => n}, socket) when is_binary(n) do
    with {size, ""} <- Integer.parse(n), true <- size in RabbitLab.prefetch_limits() do
      send_command(socket, {:prefetch, size})
    else
      _ -> {:noreply, socket}
    end
  end

  def handle_event("lose_confirm", _, socket), do: send_command(socket, :lose_confirm)
  def handle_event("track", _, socket), do: send_command(socket, :track)
  def handle_event("hold", _, socket), do: send_command(socket, :hold)
  def handle_event("idempotent", _, socket), do: send_command(socket, :idempotent)

  def handle_event(action, %{"id" => value}, socket)
      when action in ["replica", "connection"] and is_binary(value) do
    with {id, ""} <- Integer.parse(value), true <- id in 1..4 do
      cmd = if action == "replica", do: :replica, else: :connection
      send_command(socket, {cmd, id})
    else
      _ -> {:noreply, socket}
    end
  end

  def handle_event(_action, _params, socket), do: {:noreply, socket}

  defp send_command(%{assigns: %{room_pid: pid}} = socket, cmd) when is_pid(pid) do
    Room.study(pid, :rabbitmq, cmd)
    {:noreply, socket}
  end

  defp send_command(socket, _cmd), do: {:noreply, socket}

  @impl true
  def render(assigns) do
    ~H"""
    <section id={@id} class="rb-lab" aria-labelledby="rb-title">
      <div class="rq-tabs" role="group" aria-label="Experimento RabbitMQ">
        <button
          type="button"
          id="rb-section-channels"
          phx-click="section"
          phx-value-section="channels"
          phx-target={@myself}
          aria-pressed={to_string(@section == "channels")}
        >Canais e ACK</button>
        <button
          type="button"
          id="rb-section-queues"
          phx-click="section"
          phx-value-section="queues"
          phx-target={@myself}
          aria-pressed={to_string(@section == "queues")}
        >Classic × quorum</button>
        <button
          type="button"
          id="rb-section-dlx"
          phx-click="section"
          phx-value-section="dlx"
          phx-target={@myself}
          aria-pressed={to_string(@section == "dlx")}
        >Destino do DLX</button>
      </div>
      <RabbitLabView.panel
        :if={@section == "channels"}
        lab={@lab}
        reading={@readout}
        target={@myself}
      />
      <RabbitDlx.panel
        :if={@section == "dlx"}
        state={RabbitLab.dlx(@lab)}
        available={RabbitLab.majority?(@lab)}
        target={@myself}
      />
      <RabbitQueuePair.panel :if={@section == "queues"} pair={@readout.availability} target={@myself} />
    </section>
    """
  end
end
