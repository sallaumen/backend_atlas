defmodule BackendAtlasWeb.DistributionLive do
  @moduledoc "Experimento de fan-out e divisão de trabalho em duas rotas de consumo."
  use BackendAtlasWeb, :live_view

  alias BackendAtlas.Lab.{Catalog, Distribution}

  alias BackendAtlasWeb.{
    DistributionControls,
    DistributionKafka,
    DistributionRoutes,
    DistributionView
  }

  import BackendAtlasWeb.LabIcons

  @modes %{"independent" => :independent, "shared" => :shared}

  @impl true
  def mount(_params, _session, socket) do
    {:ok,
     assign(socket,
       profiles: Catalog.profiles(),
       key_input: "conta-40",
       key_error: false,
       pinned: nil,
       pin_error: nil,
       scope: :source,
       sample: %Distribution{},
       source_run: socket.assigns.capacity.run_id,
       state: Distribution.from_source(%Distribution{}, socket.assigns.capacity.published)
     )}
  end

  @impl true
  def handle_params(params, _uri, socket) do
    profile =
      Enum.find(
        socket.assigns.profiles,
        Catalog.profile(:sqs),
        &(Atom.to_string(&1.id) == params["profile"])
      )

    mode = Map.get(@modes, params["mode"], :independent)
    count = Map.get(%{"2" => 2, "3" => 3}, params["partitions"], 1)

    state =
      socket.assigns.state
      |> Distribution.configure(profile.id, mode)
      |> Distribution.resize(count)

    {:noreply, socket |> assign(key_error: false) |> project(state)}
  end

  @impl true
  def handle_event(
        "pin",
        %{"record_id" => input},
        %{assigns: %{scope: :source, state: state}} = socket
      )
      when is_binary(input) and byte_size(input) <= 32 do
    value = input |> String.trim() |> String.trim_leading("M")

    with {id, ""} <- Integer.parse(value),
         {:ok, positions} <- Distribution.locate_source(state, id) do
      {:noreply, assign(socket, pinned: positions, pin_error: nil)}
    else
      _ ->
        {:noreply,
         assign(socket, pin_error: "Use um ID já publicado, entre 1 e #{state.published}.")}
    end
  end

  def handle_event("unpin", _, socket),
    do: {:noreply, assign(socket, pinned: nil, pin_error: nil)}

  def handle_event("service", %{"profile" => name}, socket) do
    state = socket.assigns.state

    case Enum.find(socket.assigns.profiles, &(Atom.to_string(&1.id) == name)) do
      nil ->
        {:noreply, socket}

      profile ->
        {:noreply, configure(socket, Distribution.configure(state, profile.id, state.mode))}
    end
  end

  def handle_event("topology", %{"mode" => name}, socket) when is_map_key(@modes, name) do
    state = socket.assigns.state
    {:noreply, configure(socket, Distribution.configure(state, state.profile, @modes[name]))}
  end

  def handle_event("partitions", %{"count" => count}, socket) when count in ["1", "2", "3"] do
    state = socket.assigns.state
    {:noreply, configure(socket, Distribution.resize(state, String.to_integer(count)))}
  end

  def handle_event(
        "scope",
        %{"scope" => "sample"},
        %{assigns: %{capacity_running: false}} = socket
      ) do
    %{sample: sample, state: config} = socket.assigns

    sample =
      sample
      |> Distribution.configure(config.profile, config.mode)
      |> Distribution.resize(config.partition_count)

    {:noreply,
     socket
     |> assign(scope: :sample, key_error: false, pinned: nil, pin_error: nil)
     |> project(sample)}
  end

  def handle_event("scope", %{"scope" => "source"}, socket) do
    state = Distribution.from_source(socket.assigns.state, socket.assigns.capacity.published)
    {:noreply, socket |> assign(key_error: false, scope: :source) |> project(state)}
  end

  def handle_event(
        "publish_key",
        %{"key" => key},
        %{assigns: %{scope: :sample, capacity_running: false, state: %{profile: :kafka} = state}} =
          socket
      ) do
    case Distribution.publish_key(state, key) do
      {:ok, next} ->
        {:noreply,
         socket
         |> assign(key_input: String.trim(key), key_error: false, sample: next)
         |> project(next, state.published)}

      {:error, :invalid_key} ->
        {:noreply, assign(socket, key_error: true)}
    end
  end

  def handle_event(
        "publish",
        %{"count" => count},
        %{assigns: %{scope: :sample, capacity_running: false}} = socket
      )
      when count in ["1", "4"] do
    previous = socket.assigns.state
    next = Distribution.publish(previous, String.to_integer(count))
    {:noreply, socket |> assign(sample: next) |> project(next, previous.published)}
  end

  def handle_event("clear", _, %{assigns: %{scope: :sample, capacity_running: false}} = socket) do
    empty = Distribution.clear(socket.assigns.state)
    {:noreply, socket |> assign(sample: empty, key_error: false) |> project(empty)}
  end

  def handle_event(_, _, socket), do: {:noreply, socket}

  @impl true
  def handle_info({event, view}, socket) when event in [:traffic_window, :traffic_settings] do
    {:noreply, sync_source(socket, view)}
  end

  defp sync_source(socket, view) do
    %{source_run: run, scope: scope, state: state} = socket.assigns

    cond do
      run != view.run_id ->
        socket
        |> assign(
          scope: :source,
          source_run: view.run_id,
          pinned: nil,
          pin_error: nil,
          sample: %Distribution{},
          key_error: false
        )
        |> project(Distribution.from_source(state, view.published))

      scope == :sample and not view.running ->
        socket

      scope == :source and view.published == state.published ->
        socket

      true ->
        previous = if scope == :source, do: state.published

        socket
        |> assign(scope: :source, key_error: false)
        |> project(Distribution.from_source(state, view.published), previous)
    end
  end

  defp configure(socket, state) do
    query =
      URI.encode_query(%{
        "profile" => state.profile,
        "mode" => state.mode,
        "partitions" => state.partition_count
      })

    push_patch(socket, to: "/labs/mensageria/distribuicao?" <> query)
  end

  defp project(socket, state, previous_count \\ nil) do
    assign(socket, DistributionView.build(state, previous_count))
  end
end
