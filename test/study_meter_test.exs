defmodule BackendAtlas.Capacity.StudyMeterTest do
  use ExUnit.Case, async: true
  alias BackendAtlas.Capacity.{Model, Recipes, Studies, StudyMeter}

  defp setup_for(id) do
    recipe = Recipes.fetch!(id)
    model = Recipes.model(recipe)
    room = Map.merge(Model.view(model), %{run_id: 1})
    labs = Studies.open(%{}, recipe.service, room)
    labs = Enum.reduce(recipe.commands, labs, &Studies.command(&2, recipe.service, &1))
    view = Map.put(room, :studies, labs)
    {model, labs, StudyMeter.start(%{}, recipe.service, view)}
  end

  defp step({model, previous, meters}) do
    model = Model.step(model)
    room = Map.merge(Model.view(model), %{run_id: 1})
    labs = Studies.advance(previous, room)
    view = Map.put(room, :studies, labs)
    {model, labs, StudyMeter.observe(meters, view, previous)}
  end

  test "dois intervalos de oito segundos mostram as medições reais antes e depois de redistribuir líderes" do
    {model, labs, first} = setup_for(:bandwidth) |> Stream.iterate(&step/1) |> Enum.at(8)
    assert [%{sum: {96, 32, 0}, peak: {12, 4, 0}, windows: 8}] = first.kafka.results
    other = Model.configure(model, {:brokers, 2})
    view = other |> Model.view() |> Map.put(:studies, labs)
    meters = StudyMeter.start(first, :kafka, view)
    {_, _, second} = {other, labs, meters} |> Stream.iterate(&step/1) |> Enum.at(8)

    assert [%{sum: {96, 64, 0}, changes: 0}, %{sum: {96, 32, 0}, changes: 0}] =
             second.kafka.results
  end

  test "o mesmo relógio não soma duas leituras; cancelar preserva um resultado já fechado" do
    {model, labs, meters} = setup_for(:pattern) |> step()
    view = Model.view(model) |> Map.put(:studies, labs)
    assert StudyMeter.observe(meters, view, labs) == meters
    assert StudyMeter.start(meters, :redis, view) == meters
    changed = Model.configure(model, {:producer_rate, 0})
    {model, labs, closed} = {changed, labs, meters} |> Stream.iterate(&step/1) |> Enum.at(7)
    assert [%{changes: 1}] = closed.redis.results
    restarted = StudyMeter.start(closed, :redis, Map.put(Model.view(model), :studies, labs))
    assert StudyMeter.cancel(restarted, :redis) == closed
  end

  test "a medição RabbitMQ registra mudanças da cota individual por janela" do
    {model, labs, initial} = setup_for(:slow_reader) |> step()
    labs = Studies.command(labs, :rabbitmq, {:reader_rate, 1, 3})
    {_, _, meters} = {model, labs, initial} |> Stream.iterate(&step/1) |> Enum.at(7)

    assert [%{changes: 1, initial: a, latest: b, frames: [_, change | _]}] =
             meters.rabbitmq.results

    assert a.reader_rates == %{1 => 0, 2 => nil}
    assert b.reader_rates == %{1 => 3, 2 => nil}
    assert change.changed
  end

  test "os protocolos usam as unidades da própria bancada" do
    {_, labs, rabbit} = setup_for(:confirm) |> Stream.iterate(&step/1) |> Enum.at(8)
    [{admitted, effects, redelivery}] = Enum.map(rabbit.rabbitmq.results, & &1.sum)

    assert {admitted, effects, redelivery} ==
             {labs.rabbitmq.totals.admitted, labs.rabbitmq.totals.effects, 0}

    {_, _, mongo} = setup_for(:oplog) |> Stream.iterate(&step/1) |> Enum.at(8)
    assert [%{sum: {32, 0, 0}}] = mongo.mongo.results
    {_, _, redis} = setup_for(:pattern) |> Stream.iterate(&step/1) |> Enum.at(8)
    assert [%{sum: {80, 64, 0}}] = redis.redis.results
    {_, _, sqs} = setup_for(:receipt) |> Stream.iterate(&step/1) |> Enum.at(8)
    assert [%{sum: {1, 3, 2}}] = sqs.sqs.results
  end
end
