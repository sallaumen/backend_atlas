defmodule BackendAtlas.Lab.TraceQueryTest do
  use ExUnit.Case, async: true
  alias BackendAtlas.Lab.{Replay, TraceQuery}

  test "ID e tipo devem coincidir no mesmo fato e conservam os índices dos detalhes" do
    entries =
      Enum.map(
        [{:publish, "um"}, {:publish, "dois"}, :receive, :effect, :ack, :receive, :effect, :ack],
        &{:manual, &1}
      )

    frames = Replay.compare(:sqs, :redis, entries, 0).recorded_frames
    assert TraceQuery.ids(frames) == [1, 2]
    assert Enum.map(TraceQuery.run(frames, nil, "efeito"), & &1.position) == [4, 7]

    assert [%{position: 2, left: [], right: [{%{kind: :delivery}, 1}]}, %{position: 6}] =
             TraceQuery.run(frames, 2, "entrega")

    assert [%{position: 7, left: [{%{kind: :effect, message_id: 2}, 0}]}] =
             TraceQuery.run(frames, 2, "efeito")

    assert [] = TraceQuery.run(frames, 2, "dlq")
    assert length(TraceQuery.run(frames, nil, "all")) == 8
  end

  test "um evento global não se torna evidência do ID pelo fato de estar no mesmo comando" do
    frame = %{
      position: 1,
      left: [%{kind: :warning, message_id: nil}, %{kind: :effect, message_id: 3}],
      right: []
    }

    assert TraceQuery.run([frame], 3, "avisos") == []
    assert [%{left: [{_, 1}]}] = TraceQuery.run([frame], 3, "all")
  end
end
