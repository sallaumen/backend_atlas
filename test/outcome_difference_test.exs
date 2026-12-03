defmodule BackendAtlas.Lab.OutcomeDifferenceTest do
  use ExUnit.Case, async: true
  alias BackendAtlas.Lab.{OutcomeDifference, Replay, Script, Session}

  defp compare(a, b, scenario) do
    entries = Enum.map(Script.commands(scenario), &{:guided, &1})
    Replay.compare(a, b, entries)
  end

  test "retenção física e o momento do push não são perda nem efeito divergente" do
    assert %{differences: %{}} = compare(:sqs, :kafka, :happy)
    result = compare(:sqs, :redis, :happy)
    assert is_nil(OutcomeDifference.for_metric(result.differences, :result))
    assert %{position: 1, id: 1, left: 0, right: 1} = result.differences.deliveries
  end

  test "a primeira divergência aponta a ação real e continua acessível na revisão" do
    complete = Enum.reduce(1..6, Session.new(), fn _, s -> Session.dispatch(s, :next) end)
    inspection = complete |> Session.dispatch({:seek, 1}) |> Session.view()
    assert inspection.left.published == 0
    assert length(inspection.frames) == 1
    assert length(inspection.recorded_frames) == 6

    assert %{position: 2, metric: :missed, id: 1, left: 0, right: 1} =
             OutcomeDifference.for_metric(inspection.differences, :result)

    assert %{position: 5, metric: :effects, id: 1, left: 1, right: 0} =
             inspection.differences.effects

    assert Enum.at(inspection.recorded_frames, 1).right |> Enum.any?(&(&1.kind == :missed))
  end

  test "desvio para a DLQ, efeito e entrega mantêm seus próprios primeiros quadros" do
    poison = compare(:sqs, :rabbitmq, :poison)
    assert %{position: 8, id: 1, left: 0, right: 1} = poison.differences.isolated

    assert %{position: 8, metric: :isolated} =
             OutcomeDifference.for_metric(poison.differences, :result)

    before_ack = compare(:sqs, :redis, :before_ack)
    assert %{position: 9, left: 2, right: 1} = before_ack.differences.effects
  end
end
