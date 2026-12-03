defmodule BackendAtlasWeb.IngestionLive do
  @moduledoc "Bancada Broadway. Publicação, efeitos de negócio e quarentena têm leituras distintas."
  use BackendAtlasWeb, :live_view
  import BackendAtlasWeb.LabIcons
  alias BackendAtlas.Ingestion.{Sample, Store}
  alias BackendAtlasWeb.Studio

  @sources (for {name, label} <- [
                  {"processor", "Batch processor"},
                  {"reservation", "Reservation contract"},
                  {"store", "Transaction and idempotency"},
                  {"retry", "Storage retry and backoff"}
                ] do
              path = Path.expand("../../backend_atlas/ingestion/#{name}.ex", __DIR__)
              @external_resource path
              {label, File.read!(path)}
            end)

  @impl true
  def mount(_, %{"study" => profile}, socket) do
    study = profile.details()
    enabled = study.consumer in Application.fetch_env!(:backend_atlas, :ingestion_workers)
    run = new_run()

    socket =
      assign(socket,
        page_title: "Broadway · #{study.title} · Backend Atlas",
        study: study,
        enabled: enabled,
        can_publish: enabled and connected?(socket),
        run: run,
        sources: study.code ++ @sources,
        published: nil,
        busy: false,
        has_run: false,
        db_error: false,
        data: %{effects: nil, batches: [], errors: []}
      )

    if connected?(socket) and enabled, do: send(self(), :sample)
    {:ok, socket}
  end

  @impl true
  def handle_params(%{"run" => run}, _uri, socket) do
    cond do
      not Regex.match?(~r/\A[0-9a-f]{12}\z/, run) ->
        {:noreply, socket}

      run == socket.assigns.run ->
        {:noreply, assign(socket, :has_run, true)}

      true ->
        data = %{socket.assigns.data | effects: nil}

        {:noreply,
         assign(socket, run: run, has_run: true, data: data, published: nil, busy: false)}
    end
  end

  def handle_params(_, _uri, socket), do: {:noreply, socket}

  @impl true
  def handle_event(
        "publish",
        %{"mode" => mode},
        %{assigns: %{can_publish: true, busy: false, has_run: has_run}} = socket
      )
      when mode == "new" or (has_run and mode in ["repeat", "repair"]) do
    run = if mode == "new", do: new_run(), else: socket.assigns.run

    entries =
      if mode == "repair" do
        [Sample.envelope(run <> "-invalido", "pedido-" <> run, 1)]
      else
        Sample.events(run)
      end

    data = socket.assigns.data
    effects = if run == socket.assigns.run, do: data.effects, else: nil

    socket =
      socket
      |> assign(
        run: run,
        published: nil,
        has_run: true,
        busy: true,
        data: %{data | effects: effects}
      )
      |> push_patch(to: "#{socket.assigns.study.path}?run=#{run}", replace: true)

    publisher = socket.assigns.study.publisher
    {:noreply, start_async(socket, {:publish, run}, fn -> publisher.publish(entries) end)}
  end

  def handle_event(_, _, socket), do: {:noreply, socket}

  @impl true
  def handle_info(:sample, socket) do
    run = socket.assigns.run
    source = socket.assigns.study.source

    {:noreply,
     start_async(socket, {:snapshot, run}, fn -> Store.dashboard("pedido-" <> run, source) end)}
  end

  @impl true
  def handle_async({:snapshot, run}, outcome, socket) do
    Process.send_after(self(), :sample, 1_500)

    socket =
      case outcome do
        _stale when run != socket.assigns.run ->
          socket

        {:ok, {:ok, data}} ->
          assign(socket, data: data, db_error: false)

        _ ->
          assign(socket, :db_error, true)
      end

    {:noreply, socket}
  end

  def handle_async({:publish, run}, _outcome, socket) when run != socket.assigns.run,
    do: {:noreply, socket}

  def handle_async({:publish, _run}, outcome, socket) do
    text =
      case outcome do
        {:ok, {:ok, 1}} ->
          "1 publication confirmed"

        {:ok, {:ok, n}} ->
          "#{n} publications confirmed"

        {:ok, {:error, %{confirmed: n}}} ->
          "#{n} confirmed before the failure. Replay the same IDs."

        _ ->
          "Publication could not be fully confirmed. Replay the same IDs."
      end

    {:noreply, assign(socket, published: text, busy: false)}
  end

  defp new_run, do: Base.encode16(:crypto.strong_rand_bytes(6), case: :lower)
end
