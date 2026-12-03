defmodule BackendAtlas.Lab.OutcomeDifference do
  @moduledoc """
  Primeira diferença medida entre os mesmos IDs nos dois destinos. A posição
  identifica o comando que criou a diferença, mesmo quando o relógio coincide.
  Armazenamento e checkpoint variam por contrato e ficam fora destes critérios.
  """
  alias BackendAtlas.Messaging.View

  @metrics [:missed, :isolated, :effects, :deliveries]

  def observe(found, _left, _right, _frame) when map_size(found) == length(@metrics), do: found

  def observe(found, left, right, frame) do
    a = View.outcomes(left)
    b = View.outcomes(right)
    ids = a |> Map.keys() |> Enum.sort()

    @metrics
    |> Enum.reject(&Map.has_key?(found, &1))
    |> Enum.reduce(found, fn metric, found ->
      case Enum.find(ids, &(a[&1][metric] != b[&1][metric])) do
        nil -> found
        id -> Map.put(found, metric, evidence(frame, metric, id, a[id][metric], b[id][metric]))
      end
    end)
  end

  def for_metric(found, :result) do
    [:missed, :isolated, :effects]
    |> Enum.map(&found[&1])
    |> Enum.reject(&is_nil/1)
    |> Enum.min_by(& &1.position, fn -> nil end)
  end

  def for_metric(found, metric) when metric in @metrics, do: found[metric]

  defp evidence(frame, metric, id, left, right) do
    %{
      position: frame.position,
      label: frame.label,
      metric: metric,
      id: id,
      left: left,
      right: right
    }
  end
end
