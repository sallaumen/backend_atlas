defmodule BackendAtlas.Capacity.KafkaCapacityProjectionTest do
  use ExUnit.Case, async: true
  alias BackendAtlas.Capacity.{KafkaCapacity, Model, Recipes}

  test "as três projeções reproduzem o limite do mesmo modelo aplicado" do
    for p <- [1, 3, 4, 6], w <- [1, 2, 4], route <- [:hot, :balanced], fetch <- [0, 1, 4, 32] do
      config = [
        partitions: p,
        workers: w,
        routing: route,
        fetch_kib: fetch,
        replication_factor: 3,
        min_isr: 2
      ]

      model = Enum.reduce(config, Model.new(), &Model.configure(&2, &1))

      for f <- KafkaCapacity.placements(model.config) do
        view = Model.configure(model, {:brokers, f.brokers}) |> Model.view()
        row = Enum.find(view.rows, &(&1.id == :kafka))
        assert f.ceiling == row.capacity
        assert f.sustainable == row.effective_capacity
        assert f.tolerance == view.replication_factor - view.min_isr
      end
    end
  end

  test "o terceiro broker pode aumentar redundância ou ficar sem chaves ativas" do
    bandwidth = Recipes.fetch!(:bandwidth) |> Recipes.model()
    forecast = KafkaCapacity.placements(bandwidth.config)
    assert Enum.map(forecast, & &1.sustainable) == [4, 8, 8]
    hot = Model.configure(bandwidth, {:routing, :hot})
    assert Enum.map(KafkaCapacity.placements(hot.config), & &1.leaders) == [1, 1, 1]
    rf3 = %{hot.config | replication_factor: 3, min_isr: 2}
    assert Enum.map(KafkaCapacity.placements(rf3), & &1.tolerance) == [0, 0, 1]
  end
end
