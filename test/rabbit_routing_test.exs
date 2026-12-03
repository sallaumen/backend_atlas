defmodule BackendAtlas.Lab.RabbitRoutingTest do
  use ExUnit.Case, async: true
  alias BackendAtlas.Lab.RabbitRouting, as: R

  test "topic considera segmentos inteiros, # aceita zero e * exige um" do
    for {pattern, key, expected} <- [
          {"pedido.*", "pedido", false},
          {"pedido.#", "pedido", true},
          {"pedido.*", "pedido.x.y", false},
          {"pedido.*", "pedido.x", true},
          {"#.x.#.y", "x.y", true},
          {"#.x.#.y", "a.x.a.b.y", true},
          {"#.x.#.y", "x", false},
          {"#.#", "", true},
          {"*", "", false},
          {"abc", "abcd", false},
          {"abc", "ABC", false},
          {"", "", true}
        ] do
      assert R.topic?(pattern, key) == expected
    end
  end

  test "duas filas ganham duas cópias mas dois bindings para a mesma fila só geram uma" do
    c = %R{}

    assert %{
             routed: 4,
             unrouted: 1,
             copies: 6,
             deliveries: %{a: 2, b: 4},
             returns: 1,
             confirmed: 5
           } = R.project(c, :independent, 5)

    assert {:ok, %{bindings: [:a, :b], queues: [:shared], consumers: [:a]}} =
             R.locate(c, :shared, 5, 1)

    assert {:ok, %{queues: [:shared], consumers: [:b]}} = R.locate(c, :shared, 5, 5)
    assert %{copies: 4, deliveries: %{a: 2, b: 2}} = R.project(c, :shared, 5)
  end

  test "confirmações e retornos são independentes; a fila ausente nunca produz entrega" do
    for mandatory <- [true, false], confirms <- [true, false] do
      c = %R{mandatory: mandatory, confirms: confirms}
      assert {:ok, event} = R.locate(c, :independent, 4, 4)
      assert event.queues == [] and event.consumers == []
      assert event.disposition == if(mandatory, do: :returned, else: :discarded)

      assert event.signals ==
               if(mandatory, do: [:basic_return], else: []) ++
                 if(confirms, do: [:publisher_ack], else: [])
    end
  end

  test "direct interpreta curingas como literais, fanout exige binding e ignora sua chave" do
    c = R.set_exchange(%R{}, :direct)
    assert R.project(c, :independent, 5).copies == 0
    {:ok, settings} = R.bind(c, "", "#")

    assert R.project(R.set_exchange(settings, :fanout), :independent, 5).deliveries == %{
             a: 0,
             b: 5
           }

    assert R.bind(settings, <<255>>, "b") == :error
    assert R.bind(settings, "a..b", "b") == :error
    assert R.bind(settings, String.duplicate("a", 121), "b") == :error
  end

  test "projeção limitada e inspeção de IDs antigos batem com replay do ciclo" do
    for x <- [:direct, :topic, :fanout], m <- [:shared, :independent], n <- [0, 1, 9, 62] do
      c = R.example(%R{}, x)
      view = R.project(c, m, n)
      events = for id <- 1..n//1, do: elem(R.locate(c, m, n, id), 1)
      assert Enum.take(events, -5) == view.recent
      assert view.copies == Enum.sum_by(events, &length(&1.queues))
      assert view.deliveries.a == Enum.count(events, &(:a in &1.consumers))
      assert view.returns == Enum.count(events, &(:basic_return in &1.signals))
    end

    assert %{copies: 1_200_000_000, recent: records} =
             R.project(%R{}, :independent, 1_000_000_000)

    assert length(records) == 5
    assert R.locate(%R{}, :shared, 5, 0) == :error
  end
end
