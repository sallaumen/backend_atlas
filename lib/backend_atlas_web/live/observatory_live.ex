defmodule BackendAtlasWeb.ObservatoryLive do
  @moduledoc "Opera a mesa multissistema. O relógio apenas agenda transições do domínio."
  use BackendAtlasWeb, :live_view

  alias BackendAtlas.Observatory.Flow
  alias BackendAtlas.Runtime.RunCache
  alias BackendAtlasWeb.{LabNavigation, ObservatoryControls, ObservatoryRows}
  import BackendAtlasWeb.LabIcons

  @actions ~w(arm_poison repair redrive watch_next)a
  @profiles ~w(sqs rabbitmq kafka mongo redis)a
  @view_params %{"rules" => "contratos", "id" => "id"}

  @impl true
  def mount(%{"tab" => tab}, _session, socket) when tab in ["bench", "timeline", "guide"],
    do: {:ok, redirect(socket, to: BackendAtlasWeb.LabNavigation.legacy(tab))}

  def mount(_params, _session, socket) do
    {socket, key, flow} = open_run(socket)
    flow = Flow.sync_source(flow, socket.assigns.capacity)

    {:ok,
     assign(socket,
       page_title: "Falhas de entrega · Backend Atlas",
       run_key: key,
       flow: flow,
       v: Flow.view(flow),
       pulses: %{},
       expanded: nil,
       focus_detail: true,
       mode: "flow",
       settings: false,
       input_error: nil
     )}
  end

  @impl true
  def handle_params(params, _uri, socket) do
    mode =
      Enum.find_value(@view_params, "flow", fn {mode, value} ->
        value == params["visao"] && mode
      end)

    profile = service(params["servico"])

    {:noreply,
     socket |> BackendAtlasWeb.ServiceBench.open(profile) |> assign(expanded: profile, mode: mode)}
  end

  defp service(name), do: Enum.find(@profiles, &(Atom.to_string(&1) == name))

  @impl true
  def handle_event("step", _, %{assigns: %{capacity_running: false}} = socket),
    do: {:noreply, change(socket, &Flow.window(&1, 0))}

  def handle_event("reset", _, socket),
    do:
      {:noreply,
       socket
       |> change(&Flow.command(&1, :reset))
       |> assign(pulses: %{}, input_error: nil)}

  def handle_event("command", %{"action" => action}, socket) do
    case Enum.find(@actions, &(to_string(&1) == action)) do
      nil -> {:noreply, socket}
      command -> {:noreply, change(socket, &Flow.command(&1, command))}
    end
  end

  def handle_event("redrive_one", params, socket) do
    with %{"service" => name, "id" => raw_id, "generation" => raw_generation} <- params,
         profile when profile in [:sqs, :rabbitmq] <- service(name),
         {:ok, id} <- positive_integer(raw_id),
         {:ok, generation} <- positive_integer(raw_generation) do
      {:noreply, change(socket, &Flow.command(&1, {:redrive, profile, id, generation}))}
    else
      _ -> {:noreply, socket}
    end
  end

  def handle_event("faults", _, socket) do
    enabled = not socket.assigns.v.faults
    {:noreply, change(socket, &Flow.command(&1, {:faults, enabled}))}
  end

  def handle_event("settings", _, socket),
    do: {:noreply, assign(socket, settings: !socket.assigns.settings)}

  def handle_event("configure", %{"seed" => raw}, socket) when is_binary(raw) do
    case Integer.parse(raw) do
      {seed, ""} when seed in 1..999_999 ->
        {:noreply, socket |> change(&Flow.command(&1, {:seed, seed})) |> assign(input_error: nil)}

      _ ->
        {:noreply, assign(socket, input_error: "Use uma semente inteira entre 1 e 999999.")}
    end
  end

  def handle_event("mode", %{"mode" => mode}, socket) when mode in ["flow", "id", "rules"],
    do: {:noreply, push_patch(socket, to: study_path(socket.assigns.expanded, mode))}

  def handle_event("inspect", %{"service" => name}, socket) do
    case service(name) do
      nil ->
        {:noreply, socket}

      id ->
        expanded = if socket.assigns.expanded == id, do: nil, else: id
        path = study_path(expanded, socket.assigns.mode)
        {:noreply, socket |> assign(focus_detail: false) |> push_patch(to: path)}
    end
  end

  def handle_event(_, _, socket), do: {:noreply, socket}

  @impl true
  def handle_info({:traffic_window, view}, socket),
    do: {:noreply, change(socket, &Flow.window(&1, view))}

  def handle_info({:traffic_settings, view}, socket),
    do: {:noreply, change(socket, &Flow.sync_source(&1, view))}

  defp study_path(profile, mode) do
    query =
      [servico: profile, visao: @view_params[mode]]
      |> Enum.reject(fn {_key, value} -> is_nil(value) end)
      |> URI.encode_query()

    root = LabNavigation.path(:overview)
    if query == "", do: root, else: root <> "?" <> query
  end

  defp positive_integer(value) when is_binary(value) do
    case Integer.parse(value) do
      {n, ""} when n > 0 -> {:ok, n}
      _ -> :error
    end
  end

  defp positive_integer(_), do: :error

  defp open_run(socket) do
    if connected?(socket) do
      params = get_connect_params(socket) || %{}
      {key, flow} = RunCache.open(params["atlas_run"])
      {push_event(socket, "atlas:mesa", %{key: key}), key, flow}
    else
      {socket, nil, Flow.new()}
    end
  end

  defp change(socket, transition) do
    flow = transition.(socket.assigns.flow)
    :ok = RunCache.save(socket.assigns.run_key, flow)
    view = Flow.view(flow)

    pulses =
      Enum.zip_with(socket.assigns.v.rows, view.rows, fn before, row ->
        last_seq =
          case before.recent do
            [%{seq: seq} | _] -> seq
            [] -> 0
          end

        {row.id, row.recent |> Enum.take_while(&(&1.seq > last_seq)) |> Enum.reverse()}
      end)

    assign(socket, flow: flow, v: view, pulses: Map.new(pulses))
  end
end
