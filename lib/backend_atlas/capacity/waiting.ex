defmodule BackendAtlas.Capacity.Waiting do
  @moduledoc """
  Espera ao fim da janela virtual. Em cada sequência FIFO, os pendentes são
  as publicações mais novas. As leituras recém-concluídas as antecedem.
  As partições podem avançar em ritmos distintos, por isso suas observações
  só são agregadas após localizar a publicação na partição correspondente.
  """
  alias BackendAtlas.Capacity.PublicationClock

  def measure(history, second, groups) do
    oldest_period = List.last(history)
    limit = if oldest_period, do: second - oldest_period.first_second + 1, else: 0

    oldest =
      for {scope, backlog, _consumed} <- groups, backlog > 0 do
        observation(history, second, scope, backlog, limit)
      end
      |> Enum.max_by(fn {age, id} -> {age, -(id || 0)} end, fn -> nil end)

    completed =
      for {scope, backlog, consumed} <- groups,
          rank <- (backlog + 1)..(backlog + consumed)//1 do
        {age, _id} = observation(history, second, scope, rank, limit)
        age
      end
      |> Enum.sort()

    %{
      oldest: oldest && %{age: reading(elem(oldest, 0), limit), id: elem(oldest, 1)},
      completed: length(completed),
      p50: percentile(completed, 50, limit),
      p95: percentile(completed, 95, limit)
    }
  end

  defp observation(history, second, scope, rank, limit) do
    case PublicationClock.newest(history, rank, scope) do
      {id, born} -> {second - born, id}
      nil -> {limit, nil}
    end
  end

  defp percentile([], _, _), do: nil

  defp percentile(sorted, percent, limit) do
    rank = div(percent * length(sorted) + 99, 100)
    sorted |> Enum.at(rank - 1) |> reading(limit)
  end

  defp reading(0, 0), do: :unobserved
  defp reading(age, limit) when age == limit, do: {:at_least, age}
  defp reading(age, _limit), do: {:exact, age}
end
