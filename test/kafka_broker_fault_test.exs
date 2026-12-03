defmodule BackendAtlas.Capacity.KafkaBrokerFaultTest do
  use ExUnit.Case, async: true

  alias BackendAtlas.Capacity.{Drain, Model}

  test "RF1 congela a partição offline, conta a recusa antes do append e continua da posição salva" do
    model = Model.new() |> Model.configure({:replication_factor, 1}) |> Model.step()
    cut = model |> broker(1, false) |> Model.step()
    view = Model.view(cut)
    [p0, p1] = view.kafka_partitions

    assert %{id: 0, leader: nil, arrived: 0, rejected: 5, offset: 2, backlog: 3} = p0
    assert %{id: 1, leader: 2, arrived: 5, consumed: 2, offset: 4, backlog: 6} = p1

    assert %{admitted: 5, rejected: 5, total_consumed: 6, capacity: 2, effective_capacity: 0} =
             row(view)

    assert %{oldest: %{id: 5, age: {:exact, 1}}} = row(view).waiting
    assert :leaderless == Drain.estimate(view, row(view))

    recovered = cut |> broker(1, true) |> Model.step() |> Model.view()
    assert [%{leader: 1, offset: 4, arrived: 5, backlog: 6}, _] = recovered.kafka_partitions
    assert %{rejected: 0, total_rejected: 5, backlog: 15} = row(recovered)
    assert %{oldest: %{id: 9, age: {:exact, 2}}} = row(recovered).waiting

    assert row(recovered).total_consumed + row(recovered).total_rejected + row(recovered).backlog ==
             30
  end

  test "RF2 elege réplica íntegra, impede eleição desatualizada e retoma sem reverter offset" do
    model = Model.new() |> Model.configure({:partitions, 1}) |> Model.step()
    assert [%{leader: 1, isr: [1, 2]}] = Model.view(model).kafka_partitions
    failed = model |> broker(1, false) |> Model.step()

    assert [%{leader: 2, isr: [2], replica_ends: %{1 => 10, 2 => 20}}] =
             Model.view(failed).kafka_partitions

    dark = failed |> broker(2, false) |> broker(1, true) |> Model.step()

    assert [%{leader: nil, isr: [], rejected: 10, arrived: 0, consumed: 0, backlog: 16}] =
             Model.view(dark).kafka_partitions

    before_sync = dark |> broker(2, true) |> Model.view()
    assert [%{leader: 2, isr: [2]}] = before_sync.kafka_partitions
    restored = dark |> broker(2, true) |> Model.step() |> Model.view()

    assert [%{leader: 2, isr: [1, 2], replica_ends: %{1 => 30, 2 => 30}, offset: 6}] =
             restored.kafka_partitions

    assert %{admitted: 10, total_rejected: 10, backlog: 24} = row(restored)
  end

  test "corte total só permite o último ISR assumir, mesmo se outra cópia contém o mesmo offset" do
    model = Model.new() |> Model.configure({:partitions, 1}) |> Model.step()
    offline = model |> broker(1, false) |> broker(2, false)
    early = offline |> broker(1, true) |> Model.step()

    assert [%{leader: nil, rejected: 10, replica_ends: %{1 => 10, 2 => 10}}] =
             Model.view(early).kafka_partitions

    recovered = early |> broker(2, true) |> Model.view()
    assert [%{leader: 2, isr: [1, 2]}] = recovered.kafka_partitions
  end

  test "uma sala com estado e entry points anteriores continua no mesmo offset após o hot reload" do
    model = Model.new() |> Model.step()

    legacy = %{
      model
      | config: Map.drop(model.config, [:min_isr, :replication_factor, :offline_brokers]),
        topics:
          Map.new(model.topics, fn {n, t} ->
            {n,
             %{
               t
               | partitions:
                   Map.new(t.partitions, fn {id, p} ->
                     {id, Map.drop(p, [:window_writable, :replica_set, :rejected])}
                   end)
             }}
          end)
    }

    alias BackendAtlas.Capacity.Kafka
    assert [%{offset: 2, broker: 1}, _] = Kafka.positions(legacy.topics[2], 2, 3)
    assert [%{backlog: 3} | _] = Kafka.leaders(Kafka.positions(legacy.topics[2], 2, 3), 3)

    assert Kafka.step(legacy.topics[2], [11, 12], legacy.config, 2).measurement.total_consumed ==
             8

    assert Model.view(legacy).replication_factor == 1
    assert legacy |> Model.step() |> Model.view() |> row() |> Map.fetch!(:total_consumed) == 8
  end

  test "acks=all com ISR mínimo 2 bloqueia novas escritas mas permite ler o que já foi confirmado" do
    model =
      Model.new()
      |> Model.configure({:partitions, 1})
      |> Model.configure({:min_isr, 2})
      |> Model.step()

    cutoff = model |> broker(1, false) |> Model.step()

    assert [%{leader: 2, writable: false, rejected: 10, consumed: 2, offset: 4, backlog: 6}] =
             Model.view(cutoff).kafka_partitions

    assert %{capacity: 2, effective_capacity: 0} = row(Model.view(cutoff))
    back = cutoff |> broker(1, true) |> Model.step() |> Model.view()

    assert [%{leader: 2, writable: true, isr: [1, 2], consumed: 2, arrived: 10, backlog: 14}] =
             back.kafka_partitions
  end

  test "toda mudança de cluster é limitada e os tópicos conservam cópias únicas, saldos e esperas" do
    start = Model.new() |> Model.configure({:consumer_rate, 3}) |> Model.configure({:workers, 3})

    {final, _logs} =
      Enum.reduce(1..65, {start, %{}}, fn tick, {prev, logs} ->
        model =
          prev
          |> broker(rem(tick * 2, 3) + 1, rem(tick, 5) < 3)
          |> Model.configure({:routing, if(rem(tick, 7) == 2, do: :hot, else: :balanced)})
          |> Model.step()

        next_logs =
          Map.new(1..6, fn count ->
            view = model |> Model.configure({:partitions, count}) |> Model.view()
            {count, assert_positions(view, Map.get(logs, count, %{}))}
          end)

        {model, next_logs}
      end)

    assert length(final.publication_clock) <= 64
    cut = final |> broker(1, false)
    assert Model.configure(cut, {:brokers, 1}) == cut
    assert Model.configure(cut, {:replication_factor, 1}) == cut
    assert Model.configure(cut, {:broker_online, 10, true}) == cut
    assert Model.configure(cut, {:min_isr, 3}) == cut
    reset = cut |> Model.reset() |> Model.view()
    assert reset.published == 0 and reset.offline_brokers == cut.config.offline_brokers
  end

  defp assert_positions(view, before) do
    values = row(view)
    assert values.total_rejected + values.total_consumed + values.backlog == view.published
    assert values.admitted + values.rejected == length(view.window_ids)

    logs =
      Map.new(view.kafka_partitions, fn p ->
        {prior, offset} = Map.get(before, p.id, {[], 0})

        new =
          for id <- view.window_ids,
              id.partition == p.id and p.window_writable,
              do: {id.id, view.second}

        records = prior ++ new
        assert length(records) == p.offset + p.backlog
        assert p.offset == offset + p.consumed
        assert is_nil(p.leader) or p.leader in p.isr
        assert Enum.all?(p.isr, &(Map.fetch!(p.replica_ends, &1) == length(records)))
        {p.id, {records, p.offset}}
      end)

    oldest =
      logs
      |> Enum.flat_map(fn {_, {records, offset}} -> Enum.take(Enum.drop(records, offset), 1) end)
      |> Enum.min(fn -> nil end)

    assert values.waiting.oldest == oldest_observation(oldest, view.second)
    logs
  end

  defp oldest_observation(nil, _), do: nil
  defp oldest_observation({id, born}, now), do: %{id: id, age: {:exact, now - born}}

  defp row(view), do: Enum.find(view.rows, &(&1.id == :kafka))
  defp broker(model, id, online), do: Model.configure(model, {:broker_online, id, online})

  test "o seguidor retorna fora do ISR, recupera sua cota e só fica elegível ao alcançar o líder" do
    model =
      Enum.reduce(
        [partitions: 1, producer_rate: 4, catchup_rate: 2],
        Model.new(),
        &Model.configure(&2, &1)
      )
      |> Model.step()

    away = model |> broker(2, false) |> Model.step() |> Model.step()
    back = away |> broker(2, true) |> Model.step()

    assert [%{leader: 1, isr: [1], replica_ends: %{1 => 16, 2 => 6}}] =
             Model.view(back).kafka_partitions

    moved =
      back |> Model.configure({:producer_rate, 0}) |> Stream.iterate(&Model.step/1) |> Enum.at(4)

    assert [%{isr: [1], replica_ends: %{1 => 16, 2 => 14}}] = Model.view(moved).kafka_partitions
    closed = Model.step(moved)

    assert [%{isr: [1, 2], replica_ends: %{1 => 16, 2 => 16}}] =
             Model.view(closed).kafka_partitions

    assert [%{leader: 2}] =
             closed |> broker(1, false) |> Model.view() |> Map.fetch!(:kafka_partitions)
  end
end
