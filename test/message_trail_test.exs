defmodule BackendAtlas.Lab.MessageTrailTest do
  use ExUnit.Case, async: true

  alias BackendAtlas.Lab.{MessageTrail, Replay, Script}

  test "o mesmo tick pode publicar, confirmar e perder o efeito em ações distintas" do
    trail = trail(:kafka, Script.commands(:early_ack), 1)

    assert Enum.map(trail, &{&1.position, &1.time, &1.kind}) ==
             [{1, 0, :stored}, {2, 0, :delivery}, {3, 0, :ack}, {4, 0, :disconnect}]

    assert Enum.map(hd(trail).events, & &1.kind) == [:publish, :stored]
    assert Enum.at(trail, 2).events |> hd() |> Map.fetch!(:message) == "Commit · offset 1"
    assert hd(List.last(trail).events).detail =~ "efeito pendente"
  end

  test "cada cópia Redis descartada na queda identifica o seu lugar no cliente" do
    commands = [
      {:publish, "primeira"},
      :receive,
      {:publish, "segunda"},
      {:publish, "terceira"},
      :disconnect,
      :connect,
      {:publish, "quarta"}
    ]

    assert Enum.map(trail(:redis, commands, 1), & &1.kind) == [:delivery, :handler, :disconnect]

    for {id, published} <- [{2, 3}, {3, 4}] do
      [delivery, lost] = trail(:redis, commands, id)
      assert {delivery.position, delivery.kind} == {published, :delivery}
      assert {lost.position, lost.kind} == {5, :buffer_lost}
      assert Enum.all?(delivery.events ++ lost.events, &(&1.message_id == id))
    end

    assert [%{kind: :delivery, position: 7}] = trail(:redis, commands, 4)
  end

  test "os indícios de desvio e reenvio só aparecem nas ações que aconteceram" do
    commands = Script.commands(:poison) ++ [:redrive]

    for {profile, isolated} <- [sqs: 11, rabbitmq: 8] do
      trail = trail(profile, commands, 1)
      assert %{position: ^isolated} = Enum.find(trail, &(&1.kind == :dead_letter))
      assert %{kind: :redrive, position: 12} = List.last(trail)
      refute Enum.any?(trail, &(&1.kind == :effect))
    end
  end

  defp trail(profile, commands, id) do
    entries = Enum.map(commands, &{:manual, &1})
    lane = Replay.compare(profile, profile, entries).left
    MessageTrail.for_message(lane.events, lane.event_positions, id)
  end
end
