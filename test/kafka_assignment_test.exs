defmodule BackendAtlas.Capacity.KafkaAssignmentTest do
  use ExUnit.Case, async: true

  alias BackendAtlas.Capacity.Model

  test "trocar a atribuição preserva quem leu cada partição na janela fechada" do
    model = Model.new() |> Model.step() |> Model.configure({:workers, 1})

    assert [_, %{id: 1, worker: 1, window_worker: 2, consumed: 2}] =
             Model.view(model).kafka_partitions

    next = model |> Model.step() |> Model.view()
    assert Enum.all?(next.kafka_partitions, &(&1.worker == 1 and &1.window_worker == 1))
    assert Enum.sum_by(next.kafka_partitions, & &1.consumed) == 2
  end
end
