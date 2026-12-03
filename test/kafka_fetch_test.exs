defmodule BackendAtlas.Capacity.KafkaFetchTest do
  use ExUnit.Case, async: true
  alias BackendAtlas.Capacity.{Drain, KafkaFetch, KafkaFetchPlan, Model}

  defp experiment do
    Enum.reduce(
      [producer_rate: 12, workers: 4, partitions: 4, consumer_rate: 4, brokers: 1, fetch_kib: 4],
      Model.new(),
      &Model.configure(&2, &1)
    )
  end

  defp profile(view), do: Enum.find(view.rows, &(&1.id == :kafka))

  test "mudar somente o número de brokers muda de 4 para 8/s; os demais serviços conservam sua cota" do
    one = experiment() |> Model.step()
    view = Model.view(one)
    assert {profile(view).capacity, profile(view).consumed, profile(view).backlog} == {4, 4, 8}
    two = one |> Model.configure({:brokers, 2}) |> Model.step() |> Model.view()
    assert {profile(two).capacity, profile(two).consumed, profile(two).backlog} == {8, 8, 12}
    assert Enum.map(two.kafka_brokers, & &1.consumed) == [4, 4]
    assert Enum.find(two.rows, &(&1.id == :sqs)).consumed == 12
    assert {:at_least, 2} = Drain.estimate(two, profile(two))
  end

  test "uma chave quente limita o trabalho novo a um líder; broker sem partição não aumenta o teto" do
    only =
      experiment()
      |> Model.configure({:partitions, 1})
      |> Model.configure({:brokers, 3})
      |> Model.step()
      |> Model.view()

    assert {profile(only).capacity, profile(only).consumed} == {4, 4}

    hot =
      experiment()
      |> Model.configure({:brokers, 3})
      |> Model.configure({:routing, :hot})
      |> Model.step()
      |> Model.view()

    assert {profile(hot).effective_capacity, profile(hot).consumed} == {4, 4}
  end

  test "a cota gira entre leitores e não reatribui leituras da janela anterior ao derrubar o líder" do
    model = experiment() |> Model.configure({:fetch_kib, 1})

    part_ids =
      model
      |> Stream.iterate(&Model.step/1)
      |> Enum.slice(1, 4)
      |> Enum.map(fn s ->
        s
        |> Model.view()
        |> Map.fetch!(:kafka_partitions)
        |> Enum.find(&(&1.consumed > 0))
        |> Map.fetch!(:id)
      end)

    assert Enum.sort(part_ids) == [0, 1, 2, 3]

    two =
      model
      |> Model.configure({:brokers, 2})
      |> Model.configure({:replication_factor, 2})
      |> Model.step()

    previous = Model.view(two).kafka_brokers |> Enum.map(& &1.consumed)
    cut = two |> Model.configure({:broker_online, 1, false}) |> Model.view()
    assert Enum.map(cut.kafka_brokers, & &1.consumed) == previous
  end

  test "o teto respeita a conectividade exata entre líderes e leitores" do
    # Só L3 tem acesso a B2 e B3. A soma dos limites globais superestimaria a vazão.
    parts =
      for {worker, leader} <- [{1, 1}, {2, 1}, {3, 2}, {3, 3}],
          do: %{worker: worker, leader: leader}

    assert KafkaFetch.ceiling(parts, 4, 4) == 8
  end

  test "por janela nenhum broker ou trabalhador ultrapassa o seu orçamento" do
    for p <- 1..6, w <- 1..4, b <- 1..3, k <- [1, 4] do
      s =
        Enum.reduce(
          [partitions: p, workers: w, brokers: b, fetch_kib: k],
          experiment(),
          &Model.configure(&2, &1)
        )

      v = s |> Model.step() |> Model.step() |> Model.view()
      r = profile(v)
      assert Enum.all?(v.kafka_brokers, &(&1.consumed <= k))

      assert v.kafka_partitions
             |> Enum.group_by(& &1.worker, & &1.consumed)
             |> Enum.all?(fn {_, debits} -> Enum.sum(debits) <= v.consumer_rate end)

      assert r.consumed <= r.capacity
      assert v.published == r.backlog + Enum.sum_by(v.kafka_partitions, & &1.offset)
    end
  end

  test "o histórico inclui brokers removidos até a próxima janela" do
    before =
      Enum.reduce(
        [partitions: 3, brokers: 3, consumer_rate: 3, producer_rate: 9, workers: 3, fetch_kib: 0],
        experiment(),
        &Model.configure(&2, &1)
      )
      |> Model.step()

    reduced = Model.configure(before, {:brokers, 1})
    view = Model.view(reduced)

    assert Enum.map(view.kafka_last_brokers, &{&1.id, &1.consumed, &1.removed}) ==
             [{1, 3, false}, {2, 3, true}, {3, 3, true}]

    assert Enum.sum_by(view.kafka_last_brokers, & &1.consumed) == profile(view).consumed

    assert [%{id: 1, consumed: 9}] =
             reduced |> Model.step() |> Model.view() |> Map.fetch!(:kafka_last_brokers)
  end

  test "com cinco partições, quatro leitores e um líder sobrevivente, o saldo no limite converge" do
    model =
      Enum.reduce(
        [
          partitions: 5,
          workers: 4,
          brokers: 2,
          replication_factor: 2,
          fetch_kib: 2,
          producer_rate: 2,
          consumer_rate: 1
        ],
        Model.new(),
        &Model.configure(&2, &1)
      )
      |> Model.configure({:broker_online, 1, false})

    hundred = Enum.reduce(1..100, model, fn _, m -> Model.step(m) end)
    four_hundred = Enum.reduce(101..400, hundred, fn _, m -> Model.step(m) end)
    early = profile(Model.view(hundred))
    late = profile(Model.view(four_hundred))

    assert early.effective_capacity == 2
    assert early.backlog <= 2 and late.backlog == early.backlog
    assert late.total_consumed - early.total_consumed == 600
  end

  test "cada reserva cabe nos orçamentos por janela e completa a mesma parcela em todo o ciclo" do
    for p <- 1..6, w <- 1..4, b <- 1..3, {rate, limit} <- [{1, 2}, {3, 1}, {4, 8}, {7, 4}] do
      edges = for id <- 0..(p - 1), do: {id, rem(id, w) + 1, rem(id, b) + 1}
      {_, {_, slots}} = KafkaFetchPlan.for_window(nil, edges, rate, limit, 0)
      windows = Tuple.to_list(slots)
      assert length(windows) in 1..6

      for grants <- windows do
        assert budget_max(grants, fn {_p, r, _n} -> r end) <= rate
        assert budget_max(grants, fn {id, _, _n} -> rem(id, b) end) <= limit
      end

      per_partition = List.flatten(windows) |> Enum.group_by(&elem(&1, 0), &elem(&1, 2))
      share = min(rate / ceil(p / w), limit / ceil(p / b))

      assert Enum.all?(per_partition, fn {_, grants} ->
               abs(Enum.sum(grants) / length(windows) - share) < 1.0e-10
             end)
    end
  end

  defp budget_max(grants, group) do
    grants
    |> Enum.group_by(group, &elem(&1, 2))
    |> Map.values()
    |> Enum.map(&Enum.sum/1)
    |> Enum.max()
  end
end
