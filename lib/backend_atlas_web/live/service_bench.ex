defmodule BackendAtlasWeb.ServiceBench do
  @moduledoc "Abre a bancada de protocolo e acompanha o mesmo ensaio por toda a aba."
  use Phoenix.Component
  alias BackendAtlas.Capacity.Room
  alias BackendAtlasWeb.CapacityKafka

  @components %{
    sqs: BackendAtlasWeb.SqsLabLive,
    redis: BackendAtlasWeb.RedisLabLive,
    mongo: BackendAtlasWeb.MongoLabLive,
    rabbitmq: BackendAtlasWeb.RabbitLabLive
  }
  @titles %{
    kafka: "Testar brokers e réplicas",
    sqs: "Testar visibilidade e recibos",
    rabbitmq: "Testar fila, prefetch e ACK",
    mongo: "Testar cursor e retomada",
    redis: "Testar assinantes e perdas"
  }
  def title(service), do: Map.fetch!(@titles, service)
  def anchor(:kafka), do: "cap-kafka-map"
  def anchor(service), do: "live-#{service}"
  def available?(service), do: service == :kafka or is_map_key(@components, service)

  def open(%{assigns: %{capacity_room: pid}} = socket, :all) when is_pid(pid),
    do: assign(socket, :capacity, Room.open_studies(pid, Map.keys(@components)))

  def open(%{assigns: %{capacity_room: pid}} = socket, service)
      when is_pid(pid) and is_map_key(@components, service) do
    assign(socket, :capacity, Room.open_study(pid, service))
  end

  def open(socket, _service), do: socket

  attr :profile, :atom, required: true
  attr :room, :map, required: true
  attr :room_pid, :any, required: true
  attr :target, :any, default: nil

  def bench(assigns) do
    assigns = assign(assigns, :component, @components[assigns.profile])

    ~H"""
    <CapacityKafka.map :if={@profile == :kafka} view={@room} target={@target} />
    <.live_component
      :if={@component}
      module={@component}
      id={anchor(@profile)}
      room={@room}
      room_pid={@room_pid}
    />
    <BackendAtlasWeb.ProtocolMeter.panel service={@profile} room={@room} />
    """
  end
end
