defmodule BackendAtlas.Lab.DistributionTest do
  use ExUnit.Case, async: true

  alias BackendAtlas.Lab.Distribution

  test "assinaturas e grupos independentes veem os mesmos IDs" do
    for profile <- [:sqs, :rabbitmq, :kafka, :mongo, :redis] do
      state = Distribution.configure(%Distribution{}, profile, :independent)
      state = Distribution.publish(state, 4)
      assert Distribution.recent(state, :a) == [1, 2, 3, 4]
      assert Distribution.recent(state, :b) == [1, 2, 3, 4]
    end
  end

  test "cada publicação de uma fila compartilhada vai a um dos dois workers" do
    for profile <- [:sqs, :rabbitmq] do
      state = Distribution.configure(%Distribution{}, profile, :shared)
      state = state |> Distribution.publish(4) |> Distribution.publish(1)
      assert Distribution.recent(state, :a) == [1, 3, 5]
      assert Distribution.recent(state, :b) == [2, 4]
    end
  end

  test "uma partição no grupo Kafka pertence a um único consumidor" do
    state = Distribution.configure(%Distribution{}, :kafka, :shared)
    assert Distribution.recent(state, :a) == []
    state = Distribution.publish(state, 4)
    assert Distribution.recent(state, :a) == [1, 2, 3, 4]
    assert Distribution.recent(state, :b) == []
  end

  test "mudar a topologia reinterpreta os mesmos IDs, inclusive no limite da janela" do
    state = %Distribution{} |> Distribution.publish(4) |> Distribution.publish(4)
    state = Distribution.configure(state, :redis, :shared)
    assert state.mode == :independent
    assert Distribution.deliveries(state, :a) == 8
    assert Distribution.recent(state, :b) == [3, 4, 5, 6, 7, 8]
  end

  test "uma chave sempre anexa ao mesmo log e o offset cresce só nessa partição" do
    state =
      %Distribution{}
      |> Distribution.configure(:kafka, :shared)
      |> Distribution.resize(3)
      |> Distribution.publish(4)

    assert Enum.map(Distribution.recent_records(state), &{&1.key, &1.partition, &1.offset}) ==
             [{"conta-40", 0, 0}, {"conta-44", 1, 0}, {"conta-46", 2, 0}, {"conta-40", 0, 1}]

    assert Distribution.recent(state, :a) == [1, 3, 4]
    assert Distribution.recent(state, :b) == [2]
    assert {:ok, next} = Distribution.publish_key(state, " conta-44 ")

    assert List.last(Distribution.recent_records(next)) == %{
             id: 5,
             key: "conta-44",
             partition: 1,
             offset: 1
           }

    assert Distribution.recent(next, :b) == [2, 5]
    assert {:error, :invalid_key} = Distribution.publish_key(next, "   ")
    assert {:error, :invalid_key} = Distribution.publish_key(next, String.duplicate("á", 49))
  end

  test "redimensionar reinterpreta o mesmo histórico e as janelas não descartam totais" do
    state = %Distribution{} |> Distribution.configure(:kafka, :shared)
    state = Enum.reduce(1..100, state, fn _, acc -> Distribution.publish(acc, 4) end)
    assert Distribution.deliveries(state, :a) == 400
    assert Distribution.recent(state, :a) == Enum.to_list(395..400)
    three = Distribution.resize(state, 3)
    assert Distribution.deliveries(three, :a) == 300
    assert Distribution.deliveries(three, :b) == 100
    assert Distribution.recent(three, :b) == [378, 382, 386, 390, 394, 398]
    assert Enum.map(Distribution.partitions(three), & &1.count) == [200, 100, 100]
    both = Distribution.configure(three, :kafka, :independent)
    assert Distribution.recent(both, :a) == Distribution.recent(both, :b)
    assert Distribution.deliveries(both, :b) == 400
    empty = Distribution.clear(both)
    assert empty.partition_count == 3
    assert Distribution.recent_records(empty) == []
    assert Distribution.deliveries(empty, :a) == 0
  end

  test "a fonte contínua reconstrói todos os offsets e destinos mesmo na entrada tardia" do
    Enum.reduce(0..104, %Distribution{}, fn count, manual ->
      source = Distribution.from_source(%Distribution{}, count)

      for size <- 1..3 do
        reference = Distribution.resize(manual, size)
        observed = Distribution.resize(source, size)
        assert Distribution.partitions(observed) == Distribution.partitions(reference)
        assert Distribution.recent_records(observed) == Distribution.recent_records(reference)
      end

      Distribution.publish(manual, 1)
    end)

    full = %Distribution{} |> Distribution.configure(:kafka, :shared) |> Distribution.resize(3)
    full = Distribution.from_source(full, 1_000_000)
    assert Distribution.deliveries(full, :a) == 750_000
    assert Distribution.deliveries(full, :b) == 250_000
    assert List.last(Distribution.recent_records(full)).id == 1_000_000
    assert Enum.all?(Distribution.partitions(full), &(length(&1.records) <= 6))
  end

  test "uma janela de cem conta todo o tráfego e anima somente os quatro IDs finais" do
    state = Distribution.from_source(%Distribution{}, 100)
    view = BackendAtlasWeb.DistributionView.build(state, 0)
    assert state.published == 100
    assert view[:first_new] == 97
    assert Enum.all?(view[:lanes], &(&1.arrived == [97, 98, 99, 100]))
  end
end
