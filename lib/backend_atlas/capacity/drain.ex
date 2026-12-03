defmodule BackendAtlas.Capacity.Drain do
  @moduledoc """
  Quantidade de janelas necessárias para concluir o saldo atual se a fonte
  parar agora. Mantém conexão, atribuição de partições e cota dos leitores.
  """
  @type estimate ::
          {:seconds, non_neg_integer()}
          | {:at_least, non_neg_integer()}
          | :blocked
          | :discarded
          | :leaderless

  @spec estimate(map(), map()) :: estimate()
  def estimate(_view, %{id: :redis, backlog: reported, available_backlog: live})
      when reported > 0 and live == 0, do: :discarded

  def estimate(_view, %{backlog: 0}), do: {:seconds, 0}
  def estimate(%{online: false}, _row), do: :blocked
  def estimate(%{consumer_rate: 0}, _row), do: :blocked

  def estimate(view, %{id: :kafka}) do
    # Um leitor pode alternar partições, mas não emprestar sua cota a outro leitor.
    if Enum.any?(
         view.kafka_partitions,
         &(is_nil(Map.get(&1, :leader, &1.broker)) and &1.backlog > 0)
       ) do
      :leaderless
    else
      estimate_group(view)
    end
  end

  def estimate(view, %{strategy: :fanout, available_backlog: pending}),
    do: windows(pending, view.consumer_rate)

  def estimate(view, row), do: windows(row.backlog, view.workers * view.consumer_rate)

  defp estimate_group(%{fetch_kib: limit} = view) when limit > 0 do
    {:seconds, reader_seconds} = group_drain(view)
    by_broker = Enum.group_by(view.kafka_partitions, & &1.leader, & &1.backlog)
    busiest = by_broker |> Map.values() |> Enum.map(&Enum.sum/1) |> Enum.max()
    {:seconds, broker_seconds} = windows(busiest, limit)
    {:at_least, max(reader_seconds, broker_seconds)}
  end

  defp estimate_group(view), do: group_drain(view)

  defp group_drain(view) do
    view.kafka_partitions
    |> Enum.group_by(& &1.worker, & &1.backlog)
    |> Enum.map(fn {_reader, pending} -> Enum.sum(pending) end)
    |> Enum.max()
    |> windows(view.consumer_rate)
  end

  defp windows(work, rate), do: {:seconds, div(work + rate - 1, rate)}
end
