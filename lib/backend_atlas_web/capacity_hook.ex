defmodule BackendAtlasWeb.CapacityHook do
  @moduledoc "Conecta os controles comuns e entrega a cada página as janelas fechadas da sua aba."
  import Phoenix.Component, only: [assign: 2]
  import Phoenix.LiveView

  alias BackendAtlas.Capacity.{Model, Room}

  @ranges %{
    "catchup_rate" => {:catchup_rate, [0, 1, 2, 4, 8, 16, 32]},
    "fetch_kib" => {:fetch_kib, [0, 1, 2, 4, 8, 16, 32, 64]},
    "producer_rate" => {:producer_rate, 0..100},
    "consumer_rate" => {:consumer_rate, 0..100},
    "workers" => {:workers, 1..4},
    "partitions" => {:partitions, 1..6},
    "brokers" => {:brokers, 1..3},
    "replication_factor" => {:replication_factor, 1..3},
    "min_isr" => {:min_isr, 1..3}
  }

  def on_mount(:default, _, _, socket) do
    socket =
      if connected?(socket) do
        subscribe(socket, (get_connect_params(socket) || %{})["capacity_key"])
      else
        view = Map.merge(Model.view(Model.new()), %{run_id: 0, running: true})
        socket |> assign(capacity_room: nil) |> set_view(view)
      end

    socket =
      socket
      |> attach_hook(:traffic_events, :handle_event, &event/3)
      |> attach_hook(:traffic_frames, :handle_info, &frame/2)

    {:cont, socket}
  end

  defp subscribe(socket, key) do
    {pid, key, view} = Room.join(key)

    socket
    |> assign(capacity_room: pid, capacity_key: key, capacity_ref: Process.monitor(pid))
    |> set_view(view)
    |> push_event("atlas:capacity", %{key: key})
  end

  defp event("capacity:play", _, socket), do: control(socket, :play)
  defp event("capacity:reset", _, socket), do: control(socket, :reset)
  defp event("capacity:drain", _, socket), do: control(socket, {:producer_rate, 0})
  defp event("capacity:link", _, socket), do: control(socket, :link)
  defp event("capacity:preset", %{"id" => "dez_quatro"}, socket), do: control(socket, :preset)

  defp event("capacity:broker", %{"id" => id, "online" => online}, socket)
       when id in ["1", "2", "3"] and online in ["true", "false"],
       do: control(socket, {:broker_online, String.to_integer(id), online == "true"})

  defp event("capacity:broker", _, socket), do: {:halt, socket}

  defp event("capacity:meter", %{"service" => name, "action" => action}, socket)
       when action in ["start", "cancel"] do
    case Enum.find([:rabbitmq, :kafka, :sqs, :mongo, :redis], &(to_string(&1) == name)) do
      nil ->
        {:halt, socket}

      service ->
        control(socket, {:meter, if(action == "start", do: :start, else: :cancel), service})
    end
  end

  defp event("capacity:configure", params, socket) do
    case setting(params) do
      {:ok, command} -> control(socket, command)
      :error -> {:halt, socket}
    end
  end

  defp event(_, _, socket), do: {:cont, socket}

  defp setting(%{"_target" => ["arrival_pattern"], "arrival_pattern" => pattern})
       when pattern in ["steady", "burst"],
       do: {:ok, {:arrival_pattern, if(pattern == "burst", do: :burst, else: :steady)}}

  defp setting(%{"_target" => ["routing"], "routing" => value}) when value in ["balanced", "hot"],
    do: {:ok, {:routing, if(value == "hot", do: :hot, else: :balanced)}}

  defp setting(%{"_target" => [field]} = params) do
    with {key, range} <- Map.get(@ranges, field),
         raw when is_binary(raw) <- Map.get(params, field),
         {value, ""} <- Integer.parse(raw),
         true <- value in range do
      {:ok, {key, value}}
    else
      _ -> :error
    end
  end

  defp setting(_), do: :error

  defp control(socket, command) do
    Room.control(socket.assigns.capacity_room, command)
    {:halt, socket}
  end

  defp frame(
         {:DOWN, ref, :process, pid, _},
         %{assigns: %{capacity_ref: ref, capacity_room: pid}} = socket
       ) do
    past_run = socket.assigns.capacity.run_id
    socket = subscribe(socket, socket.assigns.capacity_key)
    view = socket.assigns.capacity
    send(self(), {:traffic_settings, view})

    {:halt,
     if(view.run_id == past_run,
       do: socket,
       else: assign(socket, capacity_restarted: view.run_id)
     )}
  end

  defp frame({kind, view}, socket) when kind in [:traffic_settings, :traffic_window],
    do: {:cont, set_view(socket, view)}

  defp frame(_, socket), do: {:cont, socket}

  defp set_view(socket, view) do
    restarted = socket.assigns[:capacity_restarted] == view.run_id and view.second < 12
    assign(socket, capacity: Map.put(view, :restarted, restarted), capacity_running: view.running)
  end
end
