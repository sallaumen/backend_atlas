defmodule BackendAtlas.CapacityTest do
  use ExUnit.Case, async: true
  alias BackendAtlas.Capacity.Model

  test "cada segundo admite dez IDs e sobram seis em duas partições e dois leitores a dois por segundo" do
    model = Model.new() |> Model.configure({:brokers, 3}) |> Model.step()
    view = Model.view(model)
    assert %{second: 1, published: 10} = view
    assert Enum.map(view.window_ids, & &1.id) == Enum.to_list(1..10)
    assert Enum.map(view.window_ids, & &1.partition) == [0, 1, 0, 1, 0, 1, 0, 1, 0, 1]

    for id <- [:sqs, :rabbitmq, :kafka] do
      assert %{backlog: 6, consumed: 4, history: [0, 6], delta: 6, capacity: 4} = row(model, id)
    end

    assert Enum.map(view.kafka_partitions, &{&1.arrived, &1.offset, &1.backlog}) == [
             {5, 2, 3},
             {5, 2, 3}
           ]

    assert Enum.map(view.kafka_brokers, & &1.backlog) == [3, 3, 0]
    assert Enum.map(view.kafka_partitions, & &1.worker) == [1, 2]

    for id <- [:mongo, :redis] do
      assert %{
               backlog: 8,
               pending_copies: 16,
               consumed: 2,
               copies: 4,
               copy_capacity: 4,
               capacity: 2
             } = row(model, id)
    end

    assert %{total_consumed: 8, backlog: 12, history: [0, 6, 12]} =
             model |> Model.step() |> row(:kafka)
  end

  test "vários brokers não removem o gargalo de chave ou de partição" do
    model =
      Model.new()
      |> Model.configure({:partitions, 3})
      |> Model.configure({:routing, :hot})
      |> Model.step()

    assert %{consumed: 2, backlog: 8, capacity: 4, effective_capacity: 2} = row(model, :kafka)
    assert [%{backlog: 8}, %{backlog: 0}, %{backlog: 0}] = Model.view(model).kafka_partitions
    assert row(model, :kafka) == model |> Model.configure({:brokers, 3}) |> row(:kafka)
    balanced = Model.configure(model, {:routing, :balanced})
    assert Enum.all?(Model.view(balanced).window_ids, &(&1.partition == 0))
    assert row(balanced, :kafka).effective_capacity == 3

    for count <- 1..6 do
      alternative = Model.configure(model, {:partitions, count})
      assert row(alternative, :kafka).backlog == 8
      assert Model.view(alternative).published == 10
    end

    assert [%{offset: 2}] =
             model
             |> Model.configure({:partitions, 1})
             |> Model.view()
             |> Map.fetch!(:kafka_partitions)
  end

  test "alternar tópicos preserva cada histórico e o consumidor reparte créditos entre suas partições" do
    model =
      Model.new()
      |> Model.configure({:workers, 1})
      |> Model.configure({:consumer_rate, 1})
      |> ticks(6)

    assert [%{consumed: 0, offset: 3}, %{consumed: 1, offset: 3}] =
             Model.view(model).kafka_partitions

    one = Model.configure(model, {:partitions, 1})
    assert [%{offset: 6, backlog: 54}] = Model.view(one).kafka_partitions
    assert Model.configure(one, {:partitions, 2}) == model

    increased =
      model
      |> Model.configure({:workers, 4})
      |> Model.configure({:consumer_rate, 3})
      |> Model.step()

    assert %{consumed: 6, backlog: 58, active_workers: 2} = row(increased, :kafka)
  end

  test "desligar a origem permite drenar, a taxa zero do handler conserva trabalho pendente" do
    model =
      Model.new()
      |> Model.configure({:consumer_rate, 0})
      |> ticks(3)
      |> Model.configure({:producer_rate, 0})

    assert %{consumed: 0, backlog: 30} = row(model, :kafka)
    drained = model |> Model.configure({:consumer_rate, 8}) |> ticks(2)
    assert %{published: 30, window_ids: []} = Model.view(drained)
    assert %{consumed: 14, backlog: 0, delta: -14, total_consumed: 30} = row(drained, :kafka)
    assert %{consumed: 0, backlog: 0} = drained |> Model.step() |> row(:kafka)
  end

  test "Redis conta perdas pendentes e novas por assinatura, Mongo conserva os mesmos IDs" do
    model = Model.new() |> Model.step() |> Model.configure({:online, false}) |> Model.step()

    assert %{consumed: 0, copies: 0, lost: 18, lost_copies: 36, total_lost: 18, backlog: 0} =
             row(model, :redis)

    assert %{consumed: 0, backlog: 18, pending_copies: 36, lost: 0} = row(model, :mongo)
    assert %{consumed: 0, backlog: 16, active_workers: 0} = row(model, :kafka)

    model =
      model
      |> Model.configure({:online, true})
      |> Model.configure({:producer_rate, 0})
      |> Model.step()

    assert %{lost: 0, consumed: 0, total_lost: 18} = row(model, :redis)
    assert row(model, :mongo).consumed == 2
  end

  test "um leitor novo só ganha novas publicações, retirar um leitor contabiliza suas cópias pendentes" do
    model = Model.new() |> Model.configure({:workers, 1}) |> Model.step()

    model =
      model
      |> Model.configure({:workers, 3})
      |> Model.configure({:producer_rate, 0})
      |> Model.step()

    assert %{backlog: 6, pending_copies: 6, copies: 2, consumed: 2} = row(model, :redis)

    model =
      model
      |> Model.configure({:producer_rate, 10})
      |> Model.step()
      |> Model.configure({:workers, 1})
      |> Model.step()

    assert %{retired_copies: 16, backlog: 22, pending_copies: 22} = row(model, :mongo)
  end

  test "a memória tem limites, reconfigurações inválidas são inócuas e reset preserva os parâmetros" do
    model =
      Model.new()
      |> Model.configure({:consumer_rate, 0})
      |> Model.configure({:producer_rate, 100})
      |> ticks(160)

    assert Model.view(model).published == 16_000
    assert length(Model.view(model).window_ids) == 100

    for row <- Model.view(model).rows do
      assert length(row.history) == 24
      assert row.backlog == 16_000
      assert row.total_consumed + row.total_lost + row.backlog == 16_000
    end

    assert model == Model.configure(model, {:producer_rate, -1})
    assert model == Model.configure(model, {:consumer_rate, 101})
    assert model == Model.configure(model, {:workers, 0})

    assert %{published: 0, second: 0, consumer_rate: 0, producer_rate: 100} =
             model |> Model.reset() |> Model.view()
  end

  defp ticks(model, count), do: Enum.reduce(1..count, model, fn _, m -> Model.step(m) end)
  defp row(model, id), do: Enum.find(Model.view(model).rows, &(&1.id == id))
end
