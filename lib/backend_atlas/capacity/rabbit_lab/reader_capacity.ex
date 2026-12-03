defmodule BackendAtlas.Capacity.RabbitLab.ReaderCapacity do
  @moduledoc "Cota do handler, crédito em voo e teto sustentado pelo ciclo de ACK deste ensaio."
  alias BackendAtlas.Capacity.RabbitLab.Copies

  def rate(reader, default), do: Map.get(reader, :rate_override) || default

  def available_budget(%{online: false}), do: 0

  def available_budget(state) do
    Enum.sum_by(state.readers, fn {_, reader} ->
      if reader.connected, do: rate(reader, state.rate), else: 0
    end)
  end

  def read(state, majority) do
    for {id, reader} <- Enum.sort(state.readers) do
      buffered = Copies.count(reader.inbox)
      unacked = if state.mode == :manual, do: buffered + reader.ack, else: 0
      speed = rate(reader, state.rate)
      online = state.online and reader.connected
      ceiling = ceiling(state, speed, online and majority)

      %{
        id: id,
        online: online,
        connected: reader.connected,
        rate: speed,
        override: Map.get(reader, :rate_override),
        buffered: buffered,
        after_effect: reader.ack,
        unacked: unacked,
        worked: reader.worked,
        ceiling: ceiling
      }
    end
  end

  defp ceiling(_, _rate, false), do: 0
  defp ceiling(%{mode: :manual, hold: true}, _rate, true), do: 0
  defp ceiling(%{mode: :manual, prefetch: p}, rate, true), do: min(rate, p)
  defp ceiling(%{mode: :auto}, rate, true), do: rate

  @doc "Dois canais ocupam o mesmo crédito em etapas inteiramente diferentes."
  def credit_contrast(readers) do
    for queued <- readers,
        queued.buffered > 0 and queued.buffered == queued.unacked,
        handled <- readers,
        handled.buffered == 0 and handled.after_effect == queued.unacked do
      %{waiting: queued.id, processed: handled.id, count: queued.unacked}
    end
    |> List.first()
  end

  def imbalance(%{mode: :manual, hold: false, prefetch: prefetch}, readers, 0) do
    buffered = Enum.filter(readers, &(&1.buffered > 0))

    spare =
      Enum.filter(
        readers,
        &(&1.buffered == 0 and &1.unacked < prefetch and &1.worked < &1.ceiling)
      )

    if buffered != [] and spare != [] do
      %{
        buffered: Enum.map(buffered, & &1.id),
        spare: Enum.map(spare, & &1.id),
        count: Enum.sum_by(buffered, & &1.buffered)
      }
    end
  end

  def imbalance(_, _, _), do: nil
end
