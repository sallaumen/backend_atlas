defmodule BackendAtlasWeb.ProtocolReadingTest do
  use ExUnit.Case, async: true

  alias BackendAtlas.Capacity.{Model, Studies}
  alias BackendAtlasWeb.ProtocolReading

  test "apenas bancadas abertas têm medidas e a sonda SQS aguarda uma publicação real" do
    view = view(Model.new())

    assert %{sqs: nil, rabbitmq: nil, redis: nil, mongo: nil, kafka: %{level: :ok}} =
             ProtocolReading.all(view)

    studies = Studies.open(%{}, :sqs, view)
    assert %{metrics: [], level: :waiting} = ProtocolReading.all(%{view | studies: studies}).sqs
  end

  test "a fila perde maioria mesmo com teto saudável na referência e acumula no produtor" do
    model = Model.new()
    initial = view(model)

    studies =
      Studies.open(%{}, :rabbitmq, initial)
      |> Studies.command(:rabbitmq, {:replica, 1})
      |> Studies.command(:rabbitmq, {:replica, 2})

    next = view(Model.step(model))
    study = ProtocolReading.all(%{next | studies: Studies.advance(studies, next)}).rabbitmq
    assert study.level == :alert and study.scope == "1/3 réplicas ligadas"
    assert metric(study, :producer_wait) == 10
    assert metric(study, :ready) == 0
    assert Enum.find(next.rows, &(&1.id == :rabbitmq)).consumed == 4
  end

  test "as contagens da sonda não viram taxa nem confundem amostra e DLQ da assinatura" do
    model = Model.new()

    studies =
      Studies.open(%{}, :sqs, view(model)) |> Studies.command(:sqs, {:subscription, :denied})

    next = view(Model.step(model))
    reading = ProtocolReading.all(%{next | studies: Studies.advance(studies, next)}).sqs
    assert reading.level == :alert and reading.scope == "Somente M001 · DLQ da assinatura SNS"
    assert metric(reading, :receives) == 0 and metric(reading, :effects) == 0
  end

  test "Redis conta notificações nos clientes atuais e Mongo mantém atrasos independentes" do
    model = Model.new()
    source = view(model)

    studies =
      %{}
      |> Studies.open(:redis, source)
      |> Studies.open(:mongo, source)
      |> Studies.command(:redis, {:mode, 1, :both})
      |> Studies.command(:redis, {:connected, 2, false})
      |> Studies.command(:mongo, {:pause, 1})

    next = view(Model.step(model))
    reading = ProtocolReading.all(%{next | studies: Studies.advance(studies, next)})
    assert reading.redis.level == :warn and metric(reading.redis, :received) == 15
    assert metric(reading.redis, :pending) == 13
    assert reading.mongo.level == :warn and metric(reading.mongo, :lag) == 10
    assert metric(reading.mongo, :live) == "1/2"
  end

  test "uma janela ainda não observada é distinta de zero notificações com fonte pausada" do
    model = Model.new() |> Model.configure({:producer_rate, 0}) |> Model.step()
    first = view(model)
    opened = Studies.open(%{}, :redis, first)
    assert metric(ProtocolReading.all(%{first | studies: opened}).redis, :received) == nil
    next = view(Model.step(model))
    measured = Studies.advance(opened, next)
    assert metric(ProtocolReading.all(%{next | studies: measured}).redis, :received) == 0
  end

  test "token fora do oplog difere da falha de retomada já observada" do
    initial = Model.new()
    started = view(initial)

    studies =
      %{}
      |> Studies.open(:mongo, started)
      |> Studies.command(:mongo, {:window, 12})
      |> Studies.command(:mongo, {:pause, 1})

    {_model, last} =
      Enum.reduce(1..3, {initial, %{started | studies: studies}}, fn _, {model, last} ->
        next = Model.step(model)
        state = view(next)
        {next, %{state | studies: Studies.advance(last.studies, state)}}
      end)

    # O segundo cursor também ficaria para trás a 2/s. Reabrir no fim isola
    # o token vencido do cursor que permanece desconectado.
    studies = Studies.command(last.studies, :mongo, {:fresh, 2})
    reading = ProtocolReading.all(%{last | studies: studies}).mongo
    assert reading.status == "Token fora do oplog"
    resumed = Studies.command(studies, :mongo, {:resume, 1})

    assert ProtocolReading.all(%{last | studies: resumed}).mongo.status ==
             "Retomada sem histórico"
  end

  test "o inspetor distingue uma invalidação identificável de um token de invalidate já expirado" do
    initial = Model.new()
    source = view(initial)

    studies =
      %{}
      |> Studies.open(:mongo, source)
      |> Studies.command(:mongo, {:window, 12})
      |> Studies.command(:mongo, :recreate)

    first_model = Model.step(initial)
    first = view(first_model)
    closed = Studies.advance(studies, first)
    valid = ProtocolReading.all(%{first | studies: closed}).mongo
    assert {valid.level, valid.status} == {:warn, "Stream fechado por invalidate"}

    next = view(Model.step(first_model))
    old = Studies.advance(closed, next)
    expired = ProtocolReading.all(%{next | studies: old}).mongo
    assert {expired.level, expired.status} == {:alert, "Token de invalidate fora do oplog"}
  end

  test "Kafka separa o estado atual de réplicas das recusas na janela fechada" do
    model = Model.new() |> Model.configure({:replication_factor, 1}) |> Model.step()
    cut = Model.configure(model, {:broker_online, 1, false})
    snapshot = ProtocolReading.all(view(cut)).kafka
    assert snapshot.level == :alert and metric(snapshot, :writable) == "1/2"
    assert metric(snapshot, :rejected) == 0
    assert metric(ProtocolReading.all(view(Model.step(cut))).kafka, :rejected) == 5
  end

  defp view(model), do: Map.merge(Model.view(model), %{studies: %{}, run_id: 1, running: true})

  defp metric(reading, key),
    do: Enum.find_value(reading.metrics, fn {k, _, n} -> if k == key, do: n end)
end
