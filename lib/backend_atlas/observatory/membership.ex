defmodule BackendAtlas.Observatory.Membership do
  @moduledoc "Queda, volta e troca de leitores que possuem trabalho em andamento."
  alias BackendAtlas.Observatory.{Consumer, Lane}

  def disconnect(lane, tick) do
    lane =
      Enum.reduce(Enum.sort(lane.jobs), lane, fn {reader, item}, acc ->
        acc |> Lane.release(reader) |> Consumer.recover(item, reader, tick)
      end)

    lane
    |> drain_socket(tick)
    |> Lane.event(:offline, nil, nil, tick, "Conexão dos leitores interrompida.")
  end

  defp drain_socket(%{id: :redis} = lane, tick) do
    Enum.reduce(lane.pending, %{lane | pending: []}, fn item, acc ->
      if item.in_transit do
        Lane.loss(
          acc,
          item,
          item.target,
          tick,
          "O enlace caiu antes da entrega do push ao buffer local.",
          :channel
        )
      else
        Lane.loss(
          acc,
          item,
          item.target,
          tick,
          "O corte descartou esta cópia no buffer local do assinante."
        )
      end
    end)
  end

  defp drain_socket(lane, _tick), do: lane

  def resize(%{id: :kafka} = lane, _workers, tick) do
    # A troca de membros revoga atribuições. Um efeito pré-commit pode reaparecer.
    Enum.reduce(Enum.sort(lane.jobs), lane, fn {reader, item}, acc ->
      acc |> Lane.release(reader) |> Consumer.recover(item, reader, tick)
    end)
  end

  def resize(%{id: profile} = lane, workers, tick) when profile in [:mongo, :redis] do
    {cancelled, remaining} = Enum.split_with(lane.pending, &(&1.target > workers))
    {closed, jobs} = Enum.split_with(lane.jobs, fn {reader, _} -> reader > workers end)
    removed = cancelled ++ Enum.map(closed, &elem(&1, 1))

    lane = %{
      lane
      | pending: remaining,
        jobs: Map.new(jobs),
        retired: lane.retired + length(removed)
    }

    Enum.reduce(removed, lane, fn item, acc ->
      Lane.event(
        acc,
        :retired,
        item.id,
        item.target,
        tick,
        "O operador encerrou esta assinatura e suas cópias pendentes."
      )
    end)
  end

  def resize(lane, workers, tick) do
    for {reader, item} <- Enum.sort(lane.jobs), reader > workers, reduce: lane do
      acc -> acc |> Lane.release(reader) |> Consumer.recover(item, reader, tick)
    end
  end
end
