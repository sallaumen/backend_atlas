defmodule BackendAtlas.Lab.RabbitRouting do
  @moduledoc """
  Projeção de uma configuração AMQP 0-9-1 sobre os IDs da fonte cíclica.
  Em modo independente há dois bindings para duas filas. No compartilhado,
  os mesmos bindings apontam à única fila. O turno do próximo consumidor
  avança somente quando uma cópia entra nessa fila.
  """
  @keys ["pedido.criado", "pedido.pago", "pedido.pago.br", "estoque.baixo", "pedido"]
  @exchanges ~w(direct topic fanout)a
  @window 5
  defstruct exchange: :topic,
            bindings: %{a: "pedido.*", b: "pedido.#"},
            mandatory: true,
            confirms: true

  def keys, do: @keys

  def example(config, :direct),
    do: %{config | exchange: :direct, bindings: %{a: "pedido.criado", b: "pedido.pago"}}

  def example(config, :topic),
    do: %{config | exchange: :topic, bindings: %{a: "pedido.*", b: "pedido.#"}}

  def example(config, :fanout),
    do: %{config | exchange: :fanout, bindings: %{a: "pedido", b: "estoque"}}

  def set_exchange(config, exchange) when exchange in @exchanges,
    do: %{config | exchange: exchange}

  def bind(config, a, b) do
    with {:ok, a} <- parse_binding(a), {:ok, b} <- parse_binding(b) do
      {:ok, %{config | bindings: %{a: a, b: b}}}
    end
  end

  defp parse_binding(input) when is_binary(input) and byte_size(input) <= 120 do
    cleaned = String.trim(input)

    if String.valid?(cleaned) and
         (cleaned == "" or
            Regex.match?(
              ~r/\A(?:[[:alnum:]_-]+|\*|#)(?:\.(?:[[:alnum:]_-]+|\*|#)){0,11}\z/u,
              cleaned
            )), do: {:ok, cleaned}, else: :error
  end

  defp parse_binding(_), do: :error

  defp bound?(_exchange, "", _key), do: false
  defp bound?(:fanout, _binding, _key), do: true
  defp bound?(:direct, binding, key), do: binding == key
  defp bound?(:topic, binding, key), do: topic?(binding, key)

  @doc "Palavras separadas por ponto. Cada posição é o próximo segmento ainda não consumido."
  def topic?(binding, key) do
    words = if key == "", do: [], else: String.split(key, ".")
    steps = if binding == "", do: [], else: String.split(binding, ".")
    last = length(words)

    positions =
      Enum.reduce(steps, [0], fn
        _, [] ->
          []

        "#", positions ->
          Enum.to_list(hd(positions)..last)

        term, positions ->
          for i <- positions, i < last, term == "*" or Enum.at(words, i) == term, do: i + 1
      end)

    last in positions
  end

  @doc "Reaplica o layout atual aos IDs 1..publicados. Só materializa esta janela de cinco decisões."
  def project(config, mode, published)
      when mode in [:independent, :shared] and is_integer(published) and published >= 0 do
    cycle = cycle(config)
    counts = totals(cycle, published)
    accepted = counts.a + counts.b - counts.both
    unrouted = published - accepted

    {a, b} =
      case mode do
        :independent -> {counts.a, counts.b}
        :shared -> {div(accepted + 1, 2), div(accepted, 2)}
      end

    %{
      published: published,
      routed: accepted,
      unrouted: unrouted,
      copies: a + b,
      deliveries: %{a: a, b: b},
      returns: if(config.mandatory, do: unrouted, else: 0),
      confirmed: if(config.confirms, do: published, else: 0),
      recent:
        for(
          id <- max(1, published - @window + 1)..published//1,
          do: event(config, mode, cycle, id)
        )
    }
  end

  def locate(config, mode, published, id)
      when is_integer(published) and is_integer(id) and id >= 1 and id <= published,
      do: {:ok, event(config, mode, cycle(config), id)}

  def locate(_, _, _, _), do: :error

  defp cycle(config) do
    for key <- @keys do
      matched =
        for side <- [:a, :b], bound?(config.exchange, config.bindings[side], key), do: side

      %{key: key, matched: matched}
    end
  end

  defp totals(cycle, limit) do
    cycles = div(limit, length(cycle))
    remainder = rem(limit, length(cycle))

    cycle
    |> Enum.with_index()
    |> Enum.reduce(%{a: 0, b: 0, both: 0}, fn {rule, index}, acc ->
      count = cycles + if(index < remainder, do: 1, else: 0)
      add_matches(acc, rule.matched, count)
    end)
  end

  defp add_matches(acc, [], _), do: acc
  defp add_matches(acc, [:a, :b], n), do: %{a: acc.a + n, b: acc.b + n, both: acc.both + n}
  defp add_matches(acc, [one], n), do: Map.update!(acc, one, &(&1 + n))

  defp event(config, mode, cycle, id) do
    %{key: key, matched: matched} = Enum.at(cycle, rem(id - 1, length(cycle)))
    {queues, consumers} = destinations(mode, matched, cycle, id)
    returned = queues == [] and config.mandatory

    signals =
      if(returned, do: [:basic_return], else: []) ++
        if config.confirms, do: [:publisher_ack], else: []

    %{
      id: id,
      key: key,
      bindings: matched,
      queues: queues,
      consumers: consumers,
      signals: signals,
      disposition: disposition(queues, returned)
    }
  end

  defp disposition([], true), do: :returned
  defp disposition([], false), do: :discarded
  defp disposition(_, _), do: :routed

  defp destinations(_, [], _, _), do: {[], []}
  defp destinations(:independent, matched, _, _), do: {matched, matched}

  defp destinations(:shared, _, cycle, id) do
    %{a: a, b: b, both: both} = totals(cycle, id)
    {[:shared], [if(rem(a + b - both, 2) == 1, do: :a, else: :b)]}
  end
end
