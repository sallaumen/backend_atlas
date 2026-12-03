defmodule BackendAtlasWeb.BrokerLive do
  @moduledoc "Bancada de mensageria local. A fila, o tópico e o progresso do grupo são compartilhados."
  use BackendAtlasWeb, :live_view
  alias BackendAtlas.Brokers.{Kafka, Order, Rabbit}
  alias BackendAtlasWeb.Studio

  @services %{rabbit: Rabbit, kafka: Kafka}
  @sources (for name <- ~w(rabbit kafka kafka_consumer) do
              path = Path.expand("../../backend_atlas/brokers/#{name}.ex", __DIR__)
              @external_resource path
              {name, File.read!(path)}
            end)

  @impl true
  def mount(_, _, socket) do
    socket =
      assign(socket,
        page_title: "Brokers locais · Backend Atlas",
        connected: connected?(socket),
        status: %{rabbit: :pending, kafka: :pending},
        busy: %{rabbit: false, kafka: false},
        log: %{rabbit: [], kafka: []},
        delivery: nil,
        worker: nil,
        last_offset: nil,
        input_error: nil,
        sources: Map.new(@sources)
      )

    {:ok, if(connected?(socket), do: refresh(socket), else: socket)}
  end

  @impl true
  def handle_event("refresh", _, socket), do: {:noreply, refresh(socket)}

  def handle_event("publish", %{"order" => name}, socket) do
    case {Enum.any?(socket.assigns.busy, fn {_, v} -> v end), Order.new(name)} do
      {false, {:ok, event}} ->
        socket = assign(socket, :input_error, nil)

        {:noreply,
         Enum.reduce(@services, socket, fn {key, mod}, acc ->
           run(acc, key, :publish, fn -> mod.publish(event) end)
         end)}

      {_, {:error, _}} ->
        {:noreply, assign(socket, :input_error, "Escreva um pedido de até 120 bytes.")}

      _ ->
        {:noreply, socket}
    end
  end

  def handle_event("rabbit-receive", _, %{assigns: %{busy: %{rabbit: false}}} = socket) do
    owner = self()

    {:ok, pid} =
      Task.Supervisor.start_child(BackendAtlas.BrokerTasks, fn -> hold_delivery(owner) end)

    {:noreply, socket |> busy(:rabbit, true) |> assign(worker: {pid, Process.monitor(pid)})}
  end

  def handle_event(
        "settle",
        %{"mode" => mode},
        %{assigns: %{worker: {pid, _}, delivery: d}} = socket
      )
      when not is_nil(d) and mode in ["finish", "interrupt"] do
    send(pid, {:settle, if(mode == "finish", do: :finish, else: :interrupt)})
    {:noreply, assign(socket, :delivery, nil)}
  end

  def handle_event("kafka-consume", %{"mode" => mode}, socket)
      when mode in ["finish", "interrupt"] do
    action = if mode == "finish", do: :finish, else: :interrupt
    {:noreply, run(socket, :kafka, action, fn -> Kafka.consume(action) end)}
  end

  def handle_event("replay", _, %{assigns: %{last_offset: offset}} = socket)
      when is_integer(offset) do
    {:noreply, run(socket, :kafka, :replay, fn -> Kafka.replay(offset) end)}
  end

  def handle_event(_, _, socket), do: {:noreply, socket}

  defp hold_delivery(owner) do
    monitor = Process.monitor(owner)

    result =
      Rabbit.consume(fn receipt ->
        send(owner, {:held, self(), receipt})

        receive do
          {:settle, mode} -> mode
          {:DOWN, ^monitor, :process, ^owner, _reason} -> :interrupt
        after
          120_000 -> :interrupt
        end
      end)

    send(owner, {:settled, self(), result})
  end

  @impl true
  def handle_info({:held, pid, receipt}, %{assigns: %{worker: {pid, _}}} = socket) do
    {:noreply, socket |> assign(delivery: receipt) |> query_status(:rabbit)}
  end

  def handle_info({:settled, pid, result}, %{assigns: %{worker: {pid, ref}}} = socket) do
    Process.demonitor(ref, [:flush])

    action =
      case result do
        {:ok, %{mode: mode}} -> mode
        _ -> :receive
      end

    {:noreply, socket |> assign(worker: nil, delivery: nil) |> complete(:rabbit, action, result)}
  end

  def handle_info({:DOWN, ref, :process, pid, _}, %{assigns: %{worker: {pid, ref}}} = socket) do
    {:noreply,
     socket
     |> assign(worker: nil, delivery: nil)
     |> complete(:rabbit, :receive, {:error, :connection_lost})}
  end

  defp refresh(socket), do: socket |> query_status(:rabbit) |> query_status(:kafka)

  defp query_status(socket, key) do
    mod = Map.fetch!(@services, key)
    start_async(socket, {:status, key}, fn -> mod.status() end)
  end

  defp run(socket, key, action, fun) do
    if socket.assigns.busy[key],
      do: socket,
      else: socket |> busy(key, true) |> start_async({:action, key, action}, fun)
  end

  @impl true
  def handle_async({:status, key}, {:ok, result}, socket),
    do: {:noreply, update(socket, :status, &Map.put(&1, key, result))}

  def handle_async({:status, key}, {:exit, _}, socket),
    do: {:noreply, update(socket, :status, &Map.put(&1, key, {:error, :connection_lost}))}

  def handle_async({:action, key, action}, {:ok, result}, socket),
    do: {:noreply, complete(socket, key, action, result)}

  def handle_async({:action, key, action}, {:exit, _}, socket),
    do: {:noreply, complete(socket, key, action, {:error, :connection_lost})}

  defp complete(socket, key, action, result) do
    socket =
      case {key, result} do
        {:kafka, {:ok, %{offset: n}}} -> assign(socket, :last_offset, n)
        _ -> socket
      end

    socket
    |> busy(key, false)
    |> query_status(key)
    |> update(
      :log,
      &Map.update!(&1, key, fn entries -> Enum.take([{action, result} | entries], 6) end)
    )
  end

  defp busy(socket, key, value), do: update(socket, :busy, &Map.put(&1, key, value))
end
