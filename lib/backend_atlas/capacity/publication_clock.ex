defmodule BackendAtlas.Capacity.PublicationClock do
  @moduledoc """
  Índice dos segundos de publicação. Um intervalo comprime todos os lotes
  consecutivos com ciclo, roteamento e partições graváveis iguais. O limite de 64 intervalos
  independe do número de IDs, da duração do ensaio e dos cortes de consumo.
  """
  @limit 64

  def record(history, second, before_id, after_id, cycle, routing, blocked \\ []) do
    case history do
      [%{cycle: ^cycle, routing: ^routing, blocked: ^blocked} = current | previous] ->
        [%{current | last_id: after_id} | previous]

      _ ->
        {head, tail} = Enum.split(cycle, rem(second - 1, length(cycle)))

        period = %{
          first_second: second,
          before_id: before_id,
          last_id: after_id,
          cycle: cycle,
          routing: routing,
          blocked: blocked,
          period_size: Enum.sum(cycle),
          cutoffs: Enum.scan(tail ++ head, &+/2)
        }

        [period | Enum.take(history, @limit - 1)]
    end
  end

  @doc "Localiza a enésima publicação a partir da mais recente em uma fila ou partição."
  def newest([], _rank, _scope), do: nil

  def newest([period | previous], rank, scope) when rank > 0 do
    {last_id, stride} =
      if scope in Map.get(period, :blocked, []),
        do: {period.before_id, 1},
        else: last_matching(period, scope)

    count = max(0, Integer.floor_div(last_id - period.before_id - 1, stride) + 1)

    if rank <= count do
      id = last_id - (rank - 1) * stride
      {id, published_at(period, id)}
    else
      newest(previous, rank - count, scope)
    end
  end

  defp last_matching(period, :all), do: {period.last_id, 1}
  defp last_matching(%{routing: :hot} = period, {0, _}), do: {period.last_id, 1}
  defp last_matching(%{routing: :hot} = period, {_, _}), do: {period.before_id, 1}

  defp last_matching(period, {partition, partitions}) do
    {period.last_id - Integer.mod(period.last_id - 1 - partition, partitions), partitions}
  end

  defp published_at(period, id) do
    index = id - period.before_id - 1
    cycle = div(index, period.period_size)
    position = rem(index, period.period_size)
    phase = Enum.find_index(period.cutoffs, &(&1 > position))
    period.first_second + cycle * length(period.cycle) + phase
  end
end
