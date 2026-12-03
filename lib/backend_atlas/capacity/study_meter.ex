defmodule BackendAtlas.Capacity.StudyMeter do
  @moduledoc """
  Registra oito janelas reais do relógio da sala e mantém as duas últimas
  medições completas de cada protocolo. Pausas não viram segundos sem consumo.
  """
  alias BackendAtlas.Capacity.ProtocolSample
  @windows 8

  def windows, do: @windows
  def empty, do: %{active: nil, results: []}

  def start(meters, service, room) do
    current = Map.get(meters, service, empty())

    if current.active do
      meters
    else
      config = ProtocolSample.configuration(service, room)

      sample = %{
        start: room.second,
        last: room.second,
        windows: 0,
        frames: [],
        sum: {0, 0, 0},
        peak: {0, 0, 0},
        changes: 0,
        initial: config,
        latest: config
      }

      Map.put(meters, service, %{current | active: sample})
    end
  end

  def cancel(meters, service) do
    case Map.fetch(meters, service) do
      {:ok, current} -> Map.put(meters, service, %{current | active: nil})
      :error -> meters
    end
  end

  def observe(meters, room, previous_studies) do
    Map.new(meters, fn {service, item} ->
      {service, sample(item, service, room, previous_studies)}
    end)
  end

  defp sample(%{active: nil} = item, _, _, _), do: item
  defp sample(%{active: %{last: last}} = item, _, %{second: sec}, _) when last >= sec, do: item

  defp sample(%{active: active} = item, service, room, previous_studies) do
    counts = ProtocolSample.counts(service, room, previous_studies)
    config = ProtocolSample.configuration(service, room)

    next = %{
      active
      | sum: zip3(active.sum, counts, &+/2),
        peak: zip3(active.peak, counts, &max/2),
        windows: active.windows + 1,
        last: room.second,
        latest: config,
        changes: active.changes + if(active.latest == config, do: 0, else: 1)
    }

    frame = %{second: room.second, counts: counts, changed: active.latest != config}
    next = Map.put(next, :frames, Map.get(active, :frames, []) ++ [frame])

    if next.windows == @windows do
      %{active: nil, results: Enum.take([next | item.results], 2)}
    else
      %{item | active: next}
    end
  end

  defp zip3({a, b, c}, {d, e, f}, fun), do: {fun.(a, d), fun.(b, e), fun.(c, f)}
end
