defmodule BackendAtlas.Capacity.WaitingTest do
  use ExUnit.Case, async: true

  alias BackendAtlas.Capacity.{Kafka, Model, PublicationClock}

  test "cada janela distingue uma entrega no mesmo segundo, uma espera e uma ausência" do
    assert waiting(Model.new(), :kafka) == %{oldest: nil, p50: nil, p95: nil, completed: 0}
    first = Model.step(Model.new())

    for service <- [:sqs, :rabbitmq, :kafka] do
      assert %{
               oldest: %{age: {:exact, 0}, id: 5},
               p50: {:exact, 0},
               p95: {:exact, 0},
               completed: 4
             } = waiting(first, service)
    end

    assert %{oldest: %{age: {:exact, 1}, id: 9}, p95: {:exact, 1}} =
             first |> Model.step() |> waiting(:kafka)

    burst =
      Model.new()
      |> Model.configure({:arrival_pattern, :burst})
      |> advance(4)

    assert %{oldest: %{age: {:exact, 3}, id: 17}, p50: {:exact, 3}, p95: {:exact, 3}} =
             waiting(burst, :kafka)

    assert Enum.all?(Model.view(Model.reset(burst)).rows, &is_nil(&1.waiting.oldest))
  end

  test "uma carga estável mantém idades exatas depois de mais de mil segundos" do
    model = advance(Model.new(), 1001)
    assert length(model.publication_clock) == 1
    # Já foram lidos os primeiros 4004 IDs. M4005 nasceu no segundo 401.
    assert %{oldest: %{id: 4005, age: {:exact, 600}}, p50: {:exact, 600}} =
             waiting(model, :kafka)

    assert %{oldest: %{id: 2003, age: {:exact, 800}}} = waiting(model, :mongo)
  end

  test "janelas de roteamento e carga variáveis respeitam a partição original de cada ID" do
    {_model, _publications, _partitions} =
      Enum.reduce(1..50, {Model.new(), [], %{}}, fn second, {model, publications, prior} ->
        model =
          model
          |> Model.configure({:producer_rate, rem(second * 7, 25)})
          |> Model.configure(
            {:arrival_pattern, if(rem(second, 3) == 0, do: :burst, else: :steady)}
          )
          |> Model.configure({:routing, if(rem(second, 5) == 1, do: :hot, else: :balanced)})
          |> Model.configure({:workers, rem(second, 4) + 1})
          |> Model.configure({:consumer_rate, rem(second, 8)})
          |> Model.configure({:online, rem(second, 7) != 2})
          |> Model.step()

        now = Enum.map(model.window_ids, &{&1, second, model.config.routing})
        publications = publications ++ now

        positions =
          for count <- 1..6, into: %{} do
            view = model |> Model.configure({:partitions, count}) |> Model.view()
            row = Enum.find(view.rows, &(&1.id == :kafka))

            oracle =
              Enum.map(view.kafka_partitions, fn part ->
                log =
                  Enum.filter(publications, fn {id, _, mode} ->
                    Kafka.route(id, count, mode) == part.id
                  end)

                from = get_in(prior, [count, part.id]) || 0
                done = Enum.slice(log, from, part.offset - from)
                {Enum.drop(log, part.offset), done}
              end)

            pending = Enum.flat_map(oracle, &elem(&1, 0))
            done = Enum.flat_map(oracle, &elem(&1, 1))
            assert row.waiting == observed(pending, done, second)
            {count, Map.new(view.kafka_partitions, &{&1.id, &1.offset})}
          end

        {model, publications, positions}
      end)
  end

  test "o Redis descarta IDs já admitidos durante o corte; o Mongo continua devendo a leitura ao primeiro cursor" do
    model = Model.new() |> Model.configure({:online, false}) |> advance(5)

    assert %{oldest: nil, p95: nil} = waiting(model, :redis)
    assert %{oldest: %{id: 1, age: {:exact, 4}}, p95: nil} = waiting(model, :mongo)

    resumed =
      model |> Model.configure({:workers, 4}) |> Model.configure({:online, true}) |> Model.step()

    assert %{oldest: %{id: 53, age: {:exact, 0}}, p95: {:exact, 0}, completed: 2} =
             waiting(resumed, :redis)

    assert %{oldest: %{id: 3, age: {:exact, 5}}, p95: {:exact, 5}, completed: 2} =
             waiting(resumed, :mongo)
  end

  test "ao expirar o índice, uma data desconhecida vira limite inferior identificável" do
    state = Model.configure(Model.new(), {:consumer_rate, 0})

    model =
      Enum.reduce(1..100, state, fn n, state ->
        state |> Model.configure({:producer_rate, rem(n, 2) + 1}) |> Model.step()
      end)

    assert length(model.publication_clock) == 64
    assert %{oldest: %{id: nil, age: {:at_least, 64}}} = waiting(model, :rabbitmq)
    drained = model |> Model.configure({:consumer_rate, 100}) |> Model.step()
    assert %{oldest: nil, p95: {:at_least, 65}, completed: 151} = waiting(drained, :rabbitmq)

    warm = Map.delete(model, :publication_clock)
    assert %{oldest: %{age: :unobserved}, p50: nil} = waiting(warm, :mongo)
    assert %{oldest: %{age: {:at_least, 1}}} = warm |> Model.step() |> waiting(:mongo)
  end

  test "a inversão das publicações respeita a fase inicial de uma rajada e janelas vazias" do
    model =
      Model.new() |> advance(2) |> Model.configure({:arrival_pattern, :burst}) |> advance(7)

    for {id, second} <- [{1, 1}, {20, 2}, {21, 5}, {60, 5}, {61, 9}, {100, 9}] do
      assert {^id, ^second} =
               PublicationClock.newest(model.publication_clock, model.published - id + 1, :all)
    end
  end

  defp observed(pending, done, second) do
    oldest =
      case Enum.min(pending, fn -> nil end) do
        {id, born, _} -> %{id: id, age: {:exact, second - born}}
        nil -> nil
      end

    ages = done |> Enum.map(fn {_, born, _} -> second - born end) |> Enum.sort()
    count = length(ages)
    percentile = fn q -> if count > 0, do: {:exact, Enum.at(ages, ceil(count * q) - 1)} end
    %{oldest: oldest, completed: count, p50: percentile.(0.5), p95: percentile.(0.95)}
  end

  defp advance(state, count),
    do: Enum.reduce(1..count, state, fn _, state -> Model.step(state) end)

  defp waiting(state, id), do: Enum.find(Model.view(state).rows, &(&1.id == id)).waiting
end
