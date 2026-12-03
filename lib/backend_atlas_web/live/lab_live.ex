defmodule BackendAtlasWeb.LabLive do
  @moduledoc "Bancada local de comparação de fluxos de mensageria."
  use BackendAtlasWeb, :live_view

  alias BackendAtlas.Capacity.Room
  alias BackendAtlas.Lab.{Catalog, OutcomeDifference, Session}

  alias BackendAtlasWeb.{
    ExperimentLink,
    LabNavigation,
    OutcomeInspection,
    ProtocolPair,
    ServiceBench
  }

  import BackendAtlasWeb.LabBench
  import BackendAtlasWeb.LabIcons
  import BackendAtlasWeb.LabNotes

  @commands [
    {:receive, "Receber"},
    {:effect, "Aplicar efeito"},
    {:fail, "Falhar processamento"},
    {:ack, "Confirmar"},
    {:disconnect, "Desconectar"},
    {:connect, "Reconectar"},
    {:tick, "Relógio +1"},
    {:expire, "Retenção +8"},
    {:reopen, "Abrir novo stream"},
    {:unbind, "Desfazer vínculo"},
    {:bind, "Restaurar vínculo"},
    {:enable_dlq, "Ativar DLQ"},
    {:disable_dlq, "Desativar desvio"},
    {:redrive, "Reenviar da DLQ"},
    {:idempotent, "Ativar idempotência"},
    {:non_idempotent, "Desativar idempotência"}
  ]
  @intervals %{"0.5" => 3800, "1" => 1900, "2" => 950}

  @impl true
  def mount(_params, _session, socket) do
    params = if connected?(socket), do: get_connect_params(socket) || %{}, else: %{}
    session = Session.restore(params["atlas"])
    preferences = if is_map(params["atlas_ui"]), do: params["atlas_ui"], else: %{}
    mode = if preferences["mode"] == "manual", do: "manual", else: "guided"
    speed = if Map.has_key?(@intervals, preferences["speed"]), do: preferences["speed"], else: "1"

    {:ok,
     assign(socket,
       page_title: "Mensageria · Backend Atlas",
       session: session,
       v: Session.view(session),
       profiles: Catalog.profiles(),
       scenarios: Catalog.scenarios(),
       commands: @commands,
       tab: :bench,
       protocol_pair: ProtocolPair.default(),
       mode: mode,
       follow: preferences["follow"] != false,
       speed: speed,
       interval_ms: Map.fetch!(@intervals, speed),
       motion: false,
       timer: nil,
       play_token: nil
     )}
  end

  @impl true
  def handle_params(%{"tab" => "protocolos"} = params, _uri, socket) do
    pair =
      ProtocolPair.from_params(params, socket.assigns[:protocol_pair] || ProtocolPair.default())

    {:noreply,
     socket |> stop() |> set_tab(:protocols) |> assign(protocol_pair: pair) |> open_protocols()}
  end

  def handle_params(params, _uri, socket) do
    socket = socket |> stop() |> set_tab(LabNavigation.tab(params["tab"]))

    case ExperimentLink.session(params) do
      {:ok, session} ->
        socket =
          assign(socket, session: session, v: Session.view(session), mode: "guided", follow: true)

        if connected?(socket) do
          {:noreply,
           socket
           |> push_event("atlas:session", %{snapshot: Session.dump(session)})
           |> save_preferences()
           |> push_patch(to: LabNavigation.path(:bench), replace: true)}
        else
          {:noreply, socket}
        end

      :error ->
        {:noreply, follow_source(socket)}
    end
  end

  @impl true
  def handle_event(
        "ab:profile",
        %{"side" => side, "profile" => name},
        %{assigns: %{tab: :protocols, protocol_pair: pair}} = socket
      ) do
    next = ProtocolPair.select(pair, side, name)

    {:noreply,
     if(next == pair,
       do: socket,
       else: push_patch(socket, to: ProtocolPair.path(next), replace: true)
     )}
  end

  def handle_event(
        "ab:resource",
        params,
        %{assigns: %{tab: :protocols, protocol_pair: pair, capacity_room: pid}} = socket
      )
      when is_pid(pid) do
    case ProtocolPair.action(socket.assigns.capacity, pair, params) do
      {:ok, {:room, cmd}} -> Room.control(pid, cmd)
      {:ok, {:study, service, cmd}} -> Room.study(pid, service, cmd)
      :ignore -> :ok
    end

    {:noreply, socket}
  end

  def handle_event("navigate", %{"tab" => value}, socket) do
    {:noreply, push_patch(socket, to: LabNavigation.legacy(value))}
  end

  def handle_event("mode", %{"mode" => mode}, socket) when mode in ["guided", "manual"] do
    {:noreply,
     socket
     |> stop()
     |> assign(mode: mode, follow: mode == "guided", motion: false)
     |> follow_source()
     |> save_preferences()}
  end

  def handle_event("speed", %{"speed" => speed}, socket) when is_map_key(@intervals, speed) do
    playing? = not is_nil(socket.assigns.timer)

    socket =
      socket
      |> stop()
      |> assign(speed: speed, interval_ms: Map.fetch!(@intervals, speed))
      |> save_preferences()

    {:noreply, if(playing?, do: schedule(socket), else: socket)}
  end

  def handle_event("outcome_metric", %{"metric" => raw}, socket),
    do: {:noreply, assign(socket, :difference_metric, OutcomeInspection.metric(raw))}

  def handle_event("inspect_difference", _, socket) do
    metric = socket.assigns[:difference_metric] || :result

    case OutcomeDifference.for_metric(socket.assigns.v[:differences] || %{}, metric) do
      nil ->
        {:noreply, socket}

      %{position: pos} ->
        {:noreply,
         socket
         |> hold()
         |> dispatch({:seek, pos})
         |> assign(focus_frame: pos)
         |> push_patch(to: LabNavigation.path(:timeline) <> "#trace-action-#{pos}")}
    end
  end

  def handle_event("seek", %{"position" => value}, socket) when is_binary(value) do
    case Integer.parse(value) do
      {position, ""} -> {:noreply, socket |> hold() |> dispatch({:seek, position})}
      _ -> {:noreply, socket}
    end
  end

  def handle_event("previous", _, socket) do
    {:noreply, socket |> hold() |> dispatch({:seek, max(socket.assigns.v.position - 1, 0)})}
  end

  def handle_event("latest", _, socket), do: {:noreply, socket |> hold() |> dispatch(:latest)}

  def handle_event("scenario", %{"scenario" => choice}, socket) do
    update_choice(socket, socket.assigns.scenarios, choice, &{:scenario, &1})
  end

  def handle_event("profile", %{"profile" => choice, "side" => side}, socket)
      when side in ["left", "right"] do
    side_key = if side == "left", do: :left, else: :right
    update_choice(socket, socket.assigns.profiles, choice, &{:profile, side_key, &1})
  end

  def handle_event("suggest_pair", _, socket),
    do: {:noreply, socket |> stop() |> dispatch(:suggest_pair)}

  def handle_event("lane_policy", %{"side" => side, "enabled" => enabled}, socket)
      when side in ["left", "right"] and enabled in ["true", "false"] do
    lane = if side == "left", do: :left, else: :right
    {:noreply, socket |> stop() |> dispatch({:manual, {:lane_policy, lane, enabled == "true"}})}
  end

  def handle_event("next", _, socket), do: {:noreply, socket |> hold() |> dispatch(:next)}

  def handle_event("reset", _, socket),
    do: {:noreply, socket |> stop() |> dispatch(:reset) |> follow_source()}

  def handle_event("undo", _, socket), do: {:noreply, socket |> hold() |> dispatch(:undo)}

  def handle_event("publish", %{"payload" => payload}, socket) when is_binary(payload) do
    {:noreply, socket |> stop() |> dispatch({:manual, {:publish, payload}})}
  end

  def handle_event("manual", %{"command" => value}, socket) do
    case Enum.find(@commands, fn {key, _} -> Atom.to_string(key) == value end) do
      {command, _} -> {:noreply, socket |> stop() |> dispatch({:manual, command})}
      nil -> {:noreply, socket}
    end
  end

  def handle_event("play", _, socket) do
    cond do
      socket.assigns.timer ->
        {:noreply, hold(socket)}

      socket.assigns.v.complete ->
        {:noreply, socket |> resume_follow() |> dispatch({:seek, 0}) |> turn()}

      true ->
        {:noreply, socket |> resume_follow() |> turn()}
    end
  end

  def handle_event(_, _, socket), do: {:noreply, socket}

  @impl true
  def handle_info({:turn, token}, %{assigns: %{play_token: token}} = socket),
    do: {:noreply, turn(socket)}

  def handle_info({:turn, _old}, socket), do: {:noreply, socket}

  def handle_info({:traffic_settings, _view}, %{assigns: %{tab: :protocols}} = socket),
    do: {:noreply, open_protocols(socket)}

  def handle_info({:traffic_settings, %{running: false}}, socket), do: {:noreply, stop(socket)}
  def handle_info({:traffic_settings, _}, socket), do: {:noreply, follow_source(socket)}
  def handle_info({:traffic_window, _}, socket), do: {:noreply, socket}

  defp open_protocols(socket) do
    pair = socket.assigns.protocol_pair

    Enum.reduce([pair.a, pair.b], socket, fn service, socket ->
      studies = socket.assigns.capacity[:studies] || %{}
      if Map.has_key?(studies, service), do: socket, else: ServiceBench.open(socket, service)
    end)
  end

  defp follow_source(
         %{
           assigns: %{
             follow: true,
             mode: "guided",
             capacity_running: true,
             v: %{complete: false},
             timer: nil,
             tab: tab
           }
         } = socket
       )
       when tab in [:bench, :timeline] do
    if connected?(socket), do: schedule(socket), else: socket
  end

  defp follow_source(socket), do: socket
  defp hold(socket), do: socket |> stop() |> assign(follow: false) |> save_preferences()
  defp resume_follow(socket), do: socket |> assign(follow: true) |> save_preferences()

  defp update_choice(socket, options, value, build) do
    case Enum.find(options, &(to_string(&1.id) == value)) do
      %{id: id} -> {:noreply, socket |> stop() |> dispatch(build.(id)) |> follow_source()}
      nil -> {:noreply, socket}
    end
  end

  defp turn(socket) do
    current = socket.assigns.v.position
    socket = socket |> stop() |> dispatch(:next)

    if socket.assigns.v.complete or socket.assigns.v.position == current,
      do: socket,
      else: schedule(socket)
  end

  defp schedule(socket) do
    token = make_ref()

    timer =
      Process.send_after(self(), {:turn, token}, Map.fetch!(@intervals, socket.assigns.speed))

    assign(socket, timer: timer, play_token: token)
  end

  defp save_preferences(socket) do
    push_event(socket, "atlas:preferences", Map.take(socket.assigns, [:mode, :speed, :follow]))
  end

  defp stop(socket) do
    if socket.assigns.timer, do: Process.cancel_timer(socket.assigns.timer)
    assign(socket, timer: nil, play_token: nil)
  end

  defp dispatch(socket, command) do
    session = Session.dispatch(socket.assigns.session, command)

    linear? = command == :next or match?({:manual, _}, command)
    moved? = session.journal != socket.assigns.session.journal

    socket
    |> assign(session: session, v: Session.view(session), motion: linear? and moved?)
    |> push_event("atlas:session", %{snapshot: Session.dump(session)})
  end

  defp set_tab(socket, tab) do
    assign(socket, tab: tab, motion: false, page_title: current_title(tab) <> " · Backend Atlas")
  end

  defp current_title(:protocols), do: "Comparar protocolos ao vivo"
  defp current_title(:bench), do: "Comparar entregas"
  defp current_title(:timeline), do: "Linha do tempo"
  defp current_title(:guide), do: "Guia de serviços"

  defp subtitle(:protocols),
    do: "Aplique uma falha em cada serviço e acompanhe a resposta no mesmo segundo virtual."

  defp subtitle(:bench),
    do:
      "Acompanhe uma mensagem nos dois serviços. O roteiro pausa ao chegar à última confirmação."

  defp subtitle(:timeline),
    do: "Selecione uma ação para rever aquele instante nas duas bancadas."

  defp subtitle(:guide),
    do: "Compare o destino da mensagem e a forma de recuperação em cada serviço."

  defp show_command?(key, view) when key in [:unbind, :bind],
    do: :rabbitmq in [view.left.profile, view.right.profile]

  defp show_command?(:reopen, view), do: :mongo in [view.left.profile, view.right.profile]

  defp show_command?(:idempotent, view),
    do: !Map.get(view.left, :idempotent, false) or !Map.get(view.right, :idempotent, false)

  defp show_command?(:non_idempotent, view),
    do: Map.get(view.left, :idempotent, false) or Map.get(view.right, :idempotent, false)

  defp show_command?(:enable_dlq, view),
    do:
      Enum.any?(
        [view.left, view.right],
        &(&1.profile in [:sqs, :rabbitmq] and not &1.dlq_enabled)
      )

  defp show_command?(:disable_dlq, view), do: view.left.dlq_enabled or view.right.dlq_enabled
  defp show_command?(:redrive, view), do: view.left.dead_letters + view.right.dead_letters > 0

  defp show_command?(_, _), do: true

  defp index_label(step), do: step |> Integer.to_string() |> String.pad_leading(2, "0")
end
