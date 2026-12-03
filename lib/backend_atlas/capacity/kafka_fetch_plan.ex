defmodule BackendAtlas.Capacity.KafkaFetchPlan do
  @moduledoc """
  Calendário de créditos do simulador. Cada partição legível recebe a mesma
  parcela garantida a longo prazo. O limite vem do leitor ou broker que
  compartilha sua cota entre o maior número de partições.

  A parte inteira cabe em toda janela. A fração restante completa um ciclo
  de no máximo seis janelas (o laboratório oferece até seis partições).
  Um calendário só muda se a atribuição, os líderes ou os orçamentos mudarem.
  """
  def for_window(previous, edges, rate, limit, window) do
    key = {edges, rate, limit}

    slots =
      case previous do
        {^key, slots} -> slots
        _ -> build(edges, rate, limit)
      end

    {elem(slots, rem(window, tuple_size(slots))), {key, slots}}
  end

  defp build([], _, _), do: {[]}

  defp build(edges, rate, limit) do
    readers = groups(edges, 1, rate)
    brokers = groups(edges, 2, limit)
    groups = readers ++ brokers
    ids = Enum.map(edges, &elem(&1, 0))
    {budget, tight} = Enum.min_by(groups, fn {budget, parts} -> budget / length(parts) end)
    divisor = length(tight)
    base = div(budget, divisor)
    extra = rem(budget, divisor)
    gcd = Integer.gcd(extra, divisor)
    remainder = Map.new(ids, &{&1, div(extra, gcd)})
    limits = Enum.map(groups, fn {budget, parts} -> {budget - base * length(parts), parts} end)

    subsets = Enum.reduce(ids, [[]], fn id, sets -> sets ++ Enum.map(sets, &[id | &1]) end)
    calendar(remainder, div(divisor, gcd), limits, subsets, edges, base, []) |> List.to_tuple()
  end

  defp groups(edges, field, budget) do
    edges
    |> Enum.group_by(&elem(&1, field), &elem(&1, 0))
    |> Map.values()
    |> Enum.map(&{budget, &1})
  end

  # Restam inteiros por partição e por recurso. Uma escolha precisa caber
  # agora e deixar aos demais segundos trabalho que caiba em suas cotas.
  defp calendar(_left, 0, _limits, _sets, _edges, _base, slots), do: Enum.reverse(slots)

  defp calendar(left, seconds, limits, sets, edges, base, slots) do
    extras = Enum.find(sets, &fits?(&1, left, seconds - 1, limits))

    reserved =
      Enum.map(edges, fn {id, reader, _} ->
        {id, reader, base + if(id in extras, do: 1, else: 0)}
      end)

    next = Enum.reduce(extras, left, fn id, counts -> Map.update!(counts, id, &(&1 - 1)) end)
    calendar(next, seconds - 1, limits, sets, edges, base, [reserved | slots])
  end

  defp fits?(extra, left, later, limits) do
    Enum.all?(left, fn {id, count} -> (count - if(id in extra, do: 1, else: 0)) in 0..later end) and
      Enum.all?(limits, fn {budget, ids} ->
        used = Enum.count(ids, &(&1 in extra))
        used <= budget and Enum.sum_by(ids, &Map.fetch!(left, &1)) - used <= later * budget
      end)
  end
end
