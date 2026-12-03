defmodule BackendAtlas.Observatory.TraceTest do
  use ExUnit.Case, async: true
  alias BackendAtlas.Observatory.{Flow, Lane, Trace}

  test "a trilha preserva entrada, entrega, efeito e confirmação sob pressão da fonte" do
    flow = Flow.new() |> Flow.window(100) |> Flow.window(100) |> Flow.window(100)
    row = flow |> Flow.view() |> Map.fetch!(:rows) |> Enum.find(&(&1.id == :sqs))
    assert flow.blocked > 0
    assert %{label: "M001", queued: 0, processing: 0, count: 4} = row.trace
    assert Enum.map(row.trace.events, & &1.phase) == [:publish, :deliver, :effect, :ack]
    refute Enum.any?(row.recent, &(&1.id == "M001" and &1.phase == :publish))
  end

  test "só um novo ID admitido substitui a trilha das cinco linhas" do
    flow =
      Flow.new() |> Flow.window(100) |> Flow.command(:watch_next) |> Flow.command(:arm_poison)

    full = Flow.window(flow, 100)
    assert Enum.all?(full.lanes, &(Lane.trace(&1).id == 1 and Lane.trace(&1).next))
    next = full |> Flow.window(0) |> Flow.window(0) |> Flow.window(100)

    assert Enum.all?(next.lanes, fn lane ->
             trace = Lane.trace(lane)
             trace.id == 97 and trace.poisoned_at_entry and not trace.next
           end)
  end

  test "acompanhar outro ID conserva a entrega e as métricas de cada serviço" do
    initial = Flow.new() |> Flow.window(5)
    reference = Flow.window(initial, 7)
    inspected = initial |> Flow.command(:watch_next) |> Flow.window(7)

    for {before, after_tracking} <- Enum.zip(reference.lanes, inspected.lanes) do
      assert Map.delete(before, :trace) == Map.delete(after_tracking, :trace)
      assert before.trace.id == 1 and after_tracking.trace.id == 6
    end
  end

  test "repetições longas conservam o início e delimitam a parte omitida" do
    flow = Flow.new() |> Flow.command(:poison)
    final = Enum.reduce(1..70, flow, fn _, state -> Flow.window(state, 0) end)
    row = Enum.find(Flow.view(final).rows, &(&1.id == :kafka))
    assert row.trace.count > 16 and row.trace.omitted == row.trace.count - 16
    assert length(row.trace.events) == 16
    assert [%{phase: :publish, id: "M001"} | _] = row.trace.events
    assert row.trace.events == Enum.sort_by(row.trace.events, & &1.seq)
    assert Enum.all?(row.trace.events, &(&1.id == "M001"))

    blank = Flow.command(final, :reset)
    assert Enum.all?(blank.lanes, &(Lane.trace(&1) == %Trace{}))
  end

  test "o custo de tentativas acompanha o ID mesmo depois de descartar detalhes antigos" do
    start = Flow.new() |> Flow.command(:poison)
    flow = Enum.reduce(1..75, start, fn _, state -> Flow.window(state, 0) end)
    rows = Map.new(Flow.view(flow).rows, &{&1.id, &1})

    assert rows.kafka.trace.omitted > 0
    assert %{deliver: 38, retry: 37} = rows.kafka.trace.phase_counts
    refute Map.has_key?(rows.kafka.trace.phase_counts, :effect)
    refute rows.kafka.trace.partial_counts

    assert %{deliver: 2, isolate: 1, failure: 2} = rows.sqs.trace.phase_counts
    assert %{deliver: 2, isolate: 1, failure: 2} = rows.rabbitmq.trace.phase_counts
    assert %{lost: 2, deliver: 2} = rows.redis.trace.phase_counts
    assert rows.mongo.trace.phase_counts.deliver == 2 * rows.kafka.trace.phase_counts.deliver
  end

  test "trilha iniciada antes dos acumuladores comunica o limite de sua contagem" do
    flow = Flow.new() |> Flow.command(:poison)
    flow = Enum.reduce(1..35, flow, fn _, state -> Flow.window(state, 0) end)

    lanes =
      Enum.map(flow.lanes, fn lane -> %{lane | trace: Map.delete(lane.trace, :phase_counts)} end)

    older = %{flow | lanes: lanes}
    [kafka] = Enum.filter(Flow.view(older).rows, &(&1.id == :kafka))
    assert kafka.trace.partial_counts

    next = Flow.window(older, 0)
    [updated] = Enum.filter(Flow.view(next).rows, &(&1.id == :kafka))
    assert updated.trace.partial_counts
    assert updated.trace.phase_counts.failure == kafka.trace.phase_counts.failure + 1

    [short] = Enum.filter(Flow.view(older).rows, &(&1.id == :rabbitmq))
    refute short.trace.partial_counts
    assert short.trace.phase_counts.deliver == 2
  end
end
