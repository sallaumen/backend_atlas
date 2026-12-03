defmodule BackendAtlas.Observatory.FlowTest do
  use ExUnit.Case, async: true
  alias BackendAtlas.Observatory.{Flow, Lane}

  defp row(flow, id), do: Enum.find(Flow.view(flow).rows, &(&1.id == id))
  defp ticks(flow, n), do: Enum.reduce(1..n, flow, fn _, state -> Flow.step(state) end)

  defp source(second, ids) do
    %{run_id: 11, second: second, workers: 2, partitions: 6, online: true, window_ids: ids}
  end

  test "a inspeção usa os IDs e as partições da janela e nunca produz ao avançar uma fase" do
    window = source(21, [%{id: 401, partition: 5}, %{id: 402, partition: 5}])
    state = Flow.window(Flow.new(), window)
    assert %{published: 2, tick: 1, partitions: 6} = state
    assert [%{message: nil}, %{message: "M401"}] = row(state, :kafka).readers
    assert [%{message: "M401"}, %{message: "M402"}] = row(state, :sqs).readers
    assert ^state = Flow.window(state, window)

    drained =
      Enum.reduce(22..31, state, fn second, flow -> Flow.window(flow, source(second, [])) end)

    assert %{published: 2, tick: 11} = drained
    assert row(drained, :kafka).effects == 2
    assert %{published: 2, tick: 12} = Flow.window(drained, 0)
  end

  test "o limite da inspeção conta ofertas recusadas e preserva o ID real da próxima janela" do
    arrivals = fn range -> Enum.map(range, &%{id: &1, partition: rem(&1, 6)}) end
    full = Flow.window(Flow.new(), source(1, arrivals.(1..100)))
    assert %{published: 96, blocked: 4} = full
    assert Enum.all?(full.lanes, &(Lane.outstanding(&1) <= 192))

    marked = Flow.command(full, :arm_poison)
    blocked = Flow.window(marked, source(2, arrivals.(101..200)))
    assert %{poison_next: true, published: 96, blocked: 104} = blocked

    ready =
      Enum.reduce(3..4, blocked, fn second, flow -> Flow.window(flow, source(second, [])) end)

    admitted = Flow.window(ready, source(5, arrivals.(201..202)))
    assert %{poison_next: false, published: 97, blocked: 105} = admitted

    for lane <- admitted.lanes do
      assert Enum.any?(lane.pending, &(&1.id == 201 and &1.poison))
    end
  end

  test "a configuração da fonte pausada atualiza os leitores e um novo ensaio aceita novamente o segundo um" do
    view = source(8, [%{id: 12, partition: 1}])
    original = Flow.window(Flow.new(), view)
    updated = Flow.sync_source(original, %{view | online: false, workers: 4})
    assert %{published: 1, tick: 1, workers: 4, online: false} = updated
    assert %{lost: 2} = row(updated, :redis)

    fresh = Flow.sync_source(updated, %{source(0, []) | run_id: 12, partitions: 1})
    assert %{published: 0, tick: 0, workers: 2, partitions: 1, online: true} = fresh

    assert %{published: 1, tick: 1} =
             Flow.window(fresh, %{source(1, [%{id: 1, partition: 0}]) | run_id: 12, partitions: 1})
  end

  test "um lote alimenta cinco contratos e permite enxergar C1 e C2 simultaneamente" do
    state = Flow.new() |> Flow.command(:burst) |> Flow.step()
    assert Enum.map(Flow.view(state).rows, & &1.id) == [:sqs, :rabbitmq, :kafka, :mongo, :redis]

    for id <- [:sqs, :rabbitmq] do
      assert [%{message: "M001"}, %{message: "M002"}] = row(state, id).readers
    end

    assert [%{message: "M001"}, %{status: :unassigned}] = row(state, :kafka).readers

    for id <- [:mongo, :redis] do
      assert [%{message: "M001"}, %{message: "M001"}] = row(state, id).readers
      assert row(Flow.step(state), id).duplicates == 0
    end
  end

  test "o corte depois do efeito repete o mesmo destino nas filas e nos cursores; Redis dispensa ACK" do
    state = Flow.new() |> Flow.command(:publish) |> ticks(2) |> Flow.command(:disconnect)
    assert row(state, :sqs).effects == 1
    state = state |> Flow.command(:connect) |> ticks(6)

    for id <- [:sqs, :rabbitmq, :kafka, :mongo] do
      assert row(state, id).duplicates > 0
    end

    assert %{duplicates: 0, lost: 0} = row(state, :redis)
  end

  test "M001 venenosa aguarda visibilidade no SQS; o segundo erro basta para o worker RabbitMQ" do
    state = Flow.new() |> Flow.command(:poison) |> ticks(4)
    assert row(state, :rabbitmq).dlq == ["M001"]
    assert row(state, :sqs).dlq == []
    assert row(state, :sqs).effects == 1

    [receipt | _] =
      for event <- row(state, :sqs).recent,
          event.phase == :deliver and event.id == "M001",
          do: event

    assert receipt.tick == 4

    state = ticks(state, 4)
    assert row(state, :sqs).dlq == ["M001"]

    for id <- [:kafka, :mongo, :redis], do: assert(row(state, id).dlq == [])
    assert row(state, :kafka).effects == 0
    assert row(state, :redis).lost == 2
    assert row(state, :mongo).effects == 0
    fixed = state |> Flow.command(:repair) |> Flow.command(:redrive)

    assert Enum.any?(
             row(fixed, :sqs).recent,
             &(&1.phase == :redrive and &1.detail =~ "sqs-M001.2")
           )

    fixed = ticks(fixed, 6)

    for id <- [:sqs, :rabbitmq, :kafka, :mongo],
        do: assert(row(fixed, id).effects > row(state, id).effects)

    assert row(fixed, :redis).lost == 2
  end

  test "um corte conta cada cópia Redis, incluindo a que ainda esperava no buffer" do
    s = Flow.new() |> Flow.command(:burst) |> Flow.step() |> Flow.command(:disconnect)
    assert %{lost: 4, inflight: 0, queued: 0} = row(s, :redis)
    assert Enum.count(row(s, :redis).recent, &(&1.phase == :lost and &1.origin == :reader)) == 4
    s = Flow.command(s, :publish)
    assert row(s, :redis).lost == 6
    assert Enum.count(row(s, :redis).recent, &(&1.phase == :lost and &1.origin == :channel)) == 2
    assert row(s, :sqs).queued == 3
    assert row(s, :mongo).queued == 6
  end

  test "a partição saudável progride e o bloqueio fica no cursor da partição com o item problemático" do
    s =
      Flow.new()
      |> Flow.command({:partitions, 2})
      |> Flow.command({:workers, 1})
      |> Flow.command(:poison)
      |> Flow.command(:publish)
      |> ticks(12)

    events = row(s, :kafka).recent
    assert Enum.any?(events, &(&1.id == "M002" and &1.phase == :ack))
    refute Enum.any?(events, &(&1.id == "M003" and &1.phase == :deliver))
    enlarged = Flow.command(s, {:workers, 4})
    assert row(enlarged, :kafka).capacity == 2
    assert Enum.count(row(enlarged, :kafka).readers, &(&1.status == :unassigned)) == 2
    assert Flow.view(enlarged).published == Flow.view(s).published
  end

  test "retransmissão mantém a conexão, adia ACKs e push e permite trabalho local" do
    s = Flow.new() |> Flow.command({:seed, 28}) |> Flow.command({:faults, true})
    s = s |> Flow.command(:publish) |> Flow.step() |> Flow.command(:publish) |> ticks(2)

    assert %{tick: 3, linked: true, network_state: :retransmitting, retransmissions: 1} =
             Flow.view(s)

    for id <- [:rabbitmq, :kafka, :sqs] do
      assert Enum.any?(
               row(s, id).recent,
               &(&1.phase == :delay and &1.id == "M001" and &1.origin == :reader)
             )
    end

    assert Enum.any?(
             row(s, :rabbitmq).recent,
             &(&1.phase == :effect and &1.id == "M002" and &1.tick == 3)
           )

    assert Enum.any?(
             row(s, :mongo).recent,
             &(&1.phase == :ack and &1.id == "M001" and &1.tick == 3)
           )

    assert row(s, :redis).lost == 0

    next = Flow.step(s)
    assert %{network_state: :online, retransmissions: 1} = Flow.view(next)

    assert Enum.any?(
             row(next, :sqs).recent,
             &(&1.phase == :failure and &1.id == "M001" and &1.detail =~ "Visibilidade vencida")
           )

    assert Enum.any?(
             row(next, :rabbitmq).recent,
             &(&1.phase == :ack and &1.id == "M001" and &1.tick == 4)
           )

    assert Enum.any?(
             row(next, :kafka).recent,
             &(&1.phase == :ack and &1.id == "M001" and &1.tick == 4)
           )

    refute Enum.any?(row(next, :redis).recent, &(&1.phase == :lost))

    cut = Flow.command(s, :disconnect)

    assert Enum.any?(
             row(cut, :redis).recent,
             &(&1.id == "M003" and &1.phase == :lost and &1.origin == :channel)
           )

    assert %{network_state: :cut, linked: false} = Flow.view(cut)
    assert Flow.view(Flow.command(s, {:faults, false})).network_state == :online
  end

  test "a projeção de reparo segue as cópias realmente incompatíveis e a alocação usa os mesmos índices" do
    s = Flow.new() |> Flow.command({:workers, 3}) |> Flow.command({:partitions, 4})
    assert Enum.map(row(s, :kafka).readers, & &1.partitions) == [[0, 3], [1], [2]]
    refute Flow.view(s).poisoned
    toxic = Flow.command(s, :poison) |> ticks(9)
    assert Flow.view(toxic).poisoned
    refute Flow.view(Flow.command(toxic, :repair)).poisoned
  end

  test "a semente reproduz os cortes, a pausa do produtor conserva memória e não atribui perda aos brokers" do
    run = fn seed ->
      Flow.new() |> Flow.command({:seed, seed}) |> Flow.command({:faults, true}) |> ticks(100)
    end

    assert run.(31) == run.(31)
    refute row(run.(31), :sqs).recent == row(run.(32), :sqs).recent

    full = Flow.new() |> Flow.command(:disconnect) |> ticks(2000)
    assert %{source_waiting: true, blocked: blocked, published: 96} = Flow.view(full)
    assert blocked > 0
    assert Enum.all?(full.lanes, &(Lane.outstanding(&1) <= 192 and length(&1.recent) <= 24))
    assert %{lost: 0, queued: 96} = row(full, :rabbitmq)
    assert row(full, :redis).lost == 192
    assert %{source_waiting: false} = full |> Flow.command(:connect) |> ticks(3) |> Flow.view()
  end

  test "reenvio individual remove apenas a geração observada de uma fila" do
    isolated =
      Flow.new()
      |> Flow.command(:poison)
      |> Flow.command(:poison)
      |> then(fn state -> Enum.reduce(1..12, state, fn _, acc -> Flow.window(acc, 0) end) end)

    assert row(isolated, :sqs).dlq == ["M001", "M002"]
    assert row(isolated, :rabbitmq).dlq == ["M001", "M002"]

    for profile <- [:sqs, :rabbitmq] do
      assert Enum.map(
               row(isolated, profile).quarantine,
               &Map.take(&1, [:generation, :tries, :failures])
             ) ==
               List.duplicate(%{generation: 1, tries: 2, failures: 2}, 2)

      other = if profile == :sqs, do: :rabbitmq, else: :sqs
      one = Flow.command(isolated, {:redrive, profile, 1, 1})
      assert row(one, profile).dlq == ["M002"]
      assert row(one, other).dlq == ["M001", "M002"]
      assert Flow.command(one, {:redrive, profile, 1, 1}) == one

      again = Enum.reduce(1..10, one, fn _, state -> Flow.window(state, 0) end)
      assert Enum.any?(row(again, profile).quarantine, &(&1.id == 1 and &1.generation == 2))
      assert Flow.command(again, {:redrive, profile, 1, 1}) == again

      repaired = again |> Flow.command(:repair) |> Flow.command({:redrive, profile, 1, 2})
      done = Enum.reduce(1..4, repaired, fn _, state -> Flow.window(state, 0) end)
      assert Enum.any?(row(done, profile).recent, &(&1.phase == :ack and &1.id == "M001"))
      assert row(done, profile).dlq == ["M002"]
      assert row(done, other).dlq == ["M001", "M002"]
    end

    for invalid <- [{:redrive, :kafka, 1, 1}, {:redrive, :sqs, -1, 1}, {:redrive, :sqs, 1, nil}] do
      assert Flow.command(isolated, invalid) == isolated
    end
  end
end
