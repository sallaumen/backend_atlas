defmodule BackendAtlas.Capacity.ArrivalsTest do
  use ExUnit.Case, async: true

  alias BackendAtlas.Capacity.Model

  test "a rajada conserva a média da régua e respeita o limite em cada janela" do
    assert %{arrival_pattern: :steady, cycle_counts: [10, 10, 10, 10], next_arrivals: 10} =
             Model.view(Model.new())

    burst = Model.configure(Model.new(), {:arrival_pattern, :burst})

    for rate <- 0..100 do
      model = Model.configure(burst, {:producer_rate, rate})
      cycle = Model.view(model).cycle_counts
      assert Enum.sum(cycle) == 4 * rate
      assert Enum.all?(cycle, &(&1 in 0..100))
      assert cycle == Enum.sort(cycle, :desc)
    end

    assert [40, 0, 0, 0] = Model.view(burst).cycle_counts

    assert [100, 100, 80, 0] =
             burst
             |> Model.configure({:producer_rate, 70})
             |> Model.view()
             |> Map.fetch!(:cycle_counts)
  end

  test "todas as entregas continuam nas janelas sem chegada; os IDs têm sequência entre rajadas" do
    model = Model.configure(Model.new(), {:arrival_pattern, :burst})
    windows = Enum.scan(1..5, model, fn _, state -> Model.step(state) end)
    views = Enum.map(windows, &Model.view/1)
    assert Enum.map(views, &length(&1.window_ids)) == [40, 0, 0, 0, 40]

    assert Enum.flat_map(views, &Enum.map(&1.window_ids, fn item -> item.id end)) ==
             Enum.to_list(1..80)

    assert Enum.map(views, & &1.next_arrivals) == [0, 0, 0, 40, 0]

    view = Enum.at(views, 3)
    assert view.arrival_history == [0, 40, 0, 0, 0]

    for row <- view.rows do
      assert row.total_consumed + row.total_lost + row.backlog == 40
      expected = if row.strategy == :fanout, do: 2, else: 4
      assert row.consumed_history == [0 | List.duplicate(expected, 4)]
    end

    kafka = views |> List.first() |> row(:kafka)
    assert kafka.backlog == 36
    assert row(view, :kafka).backlog == 24
  end

  test "reconfigurar preserva a fase do ciclo e os históricos independentes dos tópicos" do
    steady = Model.step(Model.new())
    model = Model.configure(steady, {:arrival_pattern, :burst})
    assert Model.view(model).next_arrivals == 0
    assert Model.view(model).window_ids == Model.view(steady).window_ids
    assert model == Model.configure(model, {:arrival_pattern, :invalid})

    model = Enum.reduce(1..34, model, fn _, state -> Model.step(state) end)
    assert Model.view(model).next_arrivals == 0
    assert Model.view(Model.reset(model)).next_arrivals == 40
    first = Model.view(model)
    alternate = model |> Model.configure({:partitions, 1}) |> Model.view()
    assert length(first.arrival_history) == 24
    assert first.arrival_history == alternate.arrival_history
    assert row(first, :kafka).consumed_history == List.duplicate(4, 24)
    assert row(alternate, :kafka).consumed_history == List.duplicate(2, 24)
  end

  test "a capacidade de drenagem enxerga o descarte do Redis antes do fechamento da janela" do
    view =
      Model.new()
      |> Model.step()
      |> Model.configure({:online, false})
      |> Model.configure({:online, true})
      |> Model.view()

    assert %{backlog: 8, available_backlog: 0, total_lost: 0} = row(view, :redis)
    assert %{backlog: 8, available_backlog: 8, total_lost: 0} = row(view, :mongo)
  end

  test "fontes já em execução começam o histórico novo na primeira janela observada" do
    old =
      Model.new()
      |> Model.step()
      |> Map.delete(:arrival_history)
      |> Map.update!(:config, &Map.delete(&1, :arrival_pattern))
      |> Map.update!(:queue, &Map.delete(&1, :consumed_history))

    assert %{arrival_pattern: :steady, arrival_history: [], next_arrivals: 10} = Model.view(old)
    assert [] = row(Model.view(old), :sqs).consumed_history

    assert %{arrival_pattern: :burst, next_arrivals: 0} =
             old |> Model.configure({:arrival_pattern, :burst}) |> Model.view()

    view = old |> Model.step() |> Model.view()
    assert view.arrival_history == [10]
    assert row(view, :sqs).consumed_history == [4]
  end

  defp row(view, id), do: Enum.find(view.rows, &(&1.id == id))
end
