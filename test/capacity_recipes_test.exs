defmodule BackendAtlas.Capacity.RecipesTest do
  use ExUnit.Case, async: true
  alias BackendAtlas.Capacity.{Model, RabbitLab, Recipes, Room}

  test "todos os links do caderno iniciam uma hipótese com comandos reconhecidos" do
    book = File.read!("priv/static/caderno.html")

    for recipe <- Recipes.all() do
      assert recipe == Recipes.lookup(recipe.service, recipe.slug)
      assert book =~ "ensaio=#{recipe.slug}"
      view = recipe |> Recipes.model() |> Model.view()
      assert Enum.all?(recipe.config, fn {key, expected} -> Map.fetch!(view, key) == expected end)
    end

    refute Recipes.lookup(:mongo, "banda")
  end

  test "um único ajuste de prefetch muda o crédito e a leitura, preservando 8 ofertas por segundo" do
    {room, lab} = slow_readers_at(2)
    before = RabbitLab.view(lab)
    assert before.ready == 13
    assert [%{buffered: 1, worked: 0}, %{worked: 1, after_effect: 1}] = before.readers
    assert lab.totals.effects == 2

    changed = RabbitLab.command(lab, {:prefetch, 8})
    next = Model.step(room) |> Model.view() |> Map.put(:run_id, 1)
    result = RabbitLab.view(RabbitLab.advance(changed, next))
    assert result.ready == 6
    assert result.worker_measured == 8
    assert [%{buffered: 8, worked: 0}, %{after_effect: 8, worked: 8}] = result.readers
  end

  defp slow_readers_at(second) do
    recipe = Recipes.fetch!(:slow_reader)
    model = Recipes.model(recipe)
    view = model |> Model.view() |> Map.put(:run_id, 1)
    lab = Enum.reduce(recipe.commands, RabbitLab.new(view), &RabbitLab.command(&2, &1))

    Enum.reduce(1..second, {model, lab}, fn _, {source, lab} ->
      source = Model.step(source)
      {source, RabbitLab.advance(lab, source |> Model.view() |> Map.put(:run_id, 1))}
    end)
  end

  test "uma receita aplica os controles antes da primeira janela e persiste após a navegação" do
    {pid, key, _} = Room.join(nil)
    on_exit(fn -> DynamicSupervisor.terminate_child(BackendAtlas.CapacitySupervisor, pid) end)
    setup = Room.control(pid, {:recipe, :prefetch})
    assert setup.second == 0
    assert setup.studies.rabbitmq.hold
    assert setup.studies.rabbitmq.prefetch == 1
    assert setup.recipe_id == :prefetch
    assert_receive {:traffic_window, %{second: 1}}, 1800
    assert {^pid, ^key, %{recipe_id: :prefetch}} = Room.join(key)
    refute Room.control(pid, :reset)[:recipe_id]
  end
end
