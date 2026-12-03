defmodule BackendAtlasWeb.LiveProtocolPairTest do
  use ExUnit.Case, async: true

  alias BackendAtlas.Capacity.{Model, Room, Studies}
  alias BackendAtlasWeb.ProtocolPair

  test "o par tem URL reproduzível e a escolha de um serviço usado pelo outro lado os inverte" do
    pair = ProtocolPair.default()
    assert %{a: :rabbitmq, b: :kafka} = pair
    assert pair == ProtocolPair.from_params(%{})
    swapped = ProtocolPair.select(pair, "a", "kafka")
    assert swapped == %{a: :kafka, b: :rabbitmq}

    assert ProtocolPair.from_params(URI.decode_query(URI.parse(ProtocolPair.path(swapped)).query)) ==
             swapped

    assert ProtocolPair.from_params(%{"a" => "redis", "b" => "redis"}).a == :redis
    assert ProtocolPair.from_params(%{"a" => "redis", "b" => "redis"}).b != :redis
    assert ProtocolPair.select(pair, "a", "bad") == pair
  end

  test "fechar o canal é idempotente mesmo se dois clientes usarem a mesma observação" do
    {pid, _, first} = Room.join(nil)
    Room.control(pid, :play)
    view = Room.open_study(pid, :rabbitmq)
    pair = ProtocolPair.default()
    event = event("a", "rabbitmq", "channel-1", "off")
    assert {:ok, {:study, :rabbitmq, cmd}} = ProtocolPair.action(view, pair, event)
    :ok = Room.study(pid, :rabbitmq, cmd)
    :ok = Room.study(pid, :rabbitmq, cmd)
    fresh = Room.open_study(pid, :rabbitmq)
    refute fresh.studies.rabbitmq.readers[1].connected
    assert fresh.run_id == first.run_id
    assert {:ok, {:study, :rabbitmq, ^cmd}} = ProtocolPair.action(fresh, pair, event)
    assert :ignore == ProtocolPair.action(fresh, ProtocolPair.select(pair, "a", "redis"), event)
    assert fresh.kafka_brokers == first.kafka_brokers

    assert {:ok, {:study, :rabbitmq, reopen}} =
             ProtocolPair.action(view, pair, event("a", "rabbitmq", "channel-1", "on"))

    Room.study(pid, :rabbitmq, reopen)
    assert Room.open_study(pid, :rabbitmq).studies.rabbitmq.readers[1].connected
  end

  test "a segunda bancada aciona o broker individual e mantém o quórum e os canais do RabbitMQ" do
    {pid, _, _} = Room.join(nil)
    view = Room.open_study(pid, :rabbitmq)
    pair = ProtocolPair.default()

    assert {:ok, {:room, command}} =
             ProtocolPair.action(view, pair, event("b", "kafka", "broker-1", "off"))

    cut = Room.control(pid, command)
    repeated = Room.control(pid, command)
    assert cut.kafka_partitions == repeated.kafka_partitions
    assert cut.studies.rabbitmq == view.studies.rabbitmq
    assert hd(cut.kafka_partitions).leader == 2

    assert {:ok, {:room, ^command}} =
             ProtocolPair.action(cut, pair, event("b", "kafka", "broker-1", "off"))

    assert :ignore == ProtocolPair.action(cut, pair, event("b", "redis", "client-1", "off"))
    assert :ignore == ProtocolPair.action(cut, pair, event("b", "kafka", "broker-9", "off"))
  end

  test "a amostra SQS e as notificações Redis preservam o escopo ao avaliar dois protocolos" do
    room = Map.merge(Model.view(Model.new()), %{run_id: 1, studies: %{}})
    studies = %{} |> Studies.open(:sqs, room) |> Studies.open(:redis, room)
    pair = ProtocolPair.from_params(%{"a" => "sqs", "b" => "redis"})
    [sqs, redis] = ProtocolPair.panels(%{room | studies: studies}, pair)
    assert sqs.reading.scope == "Sonda de um único ID"
    assert sqs.reading.metrics == []
    assert Enum.all?(sqs.extras, fn {_, _, unit, _} -> unit == "amostras acumuladas" end)

    assert Enum.any?(redis.reading.metrics, fn {key, _, value} ->
             key == :received and is_nil(value)
           end)

    assert {:ok, {:study, :sqs, {:handler, :broken}}} =
             ProtocolPair.action(
               %{room | studies: studies},
               pair,
               event("a", "sqs", "handler", "off")
             )
  end

  defp event(side, service, key, set),
    do: %{"side" => side, "service" => service, "target" => key, "set" => set}
end
