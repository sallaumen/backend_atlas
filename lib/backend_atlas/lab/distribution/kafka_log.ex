defmodule BackendAtlas.Lab.Distribution.KafkaLog do
  @moduledoc "Projeções de logs Kafka por quantidade de partições, com retenção de seis IDs por partição."

  @window 6
  @empty_log %{count: 0, recent: []}

  @type publication :: %{
          id: pos_integer(),
          key: String.t(),
          partition: non_neg_integer(),
          offset: non_neg_integer()
        }
  @typep log :: %{count: non_neg_integer(), recent: [publication()]}
  @type t :: %{optional({1..3, non_neg_integer()}) => log()}
  @type side :: :a | :b
  @type partition ::
          %{
            id: non_neg_integer(),
            count: non_neg_integer(),
            records: [publication()],
            sides: [side()]
          }

  @spec append(t(), pos_integer(), String.t()) :: t()
  def append(logs, id, key) do
    hash = :erlang.crc32(key)

    Enum.reduce(1..3, logs, fn size, acc ->
      partition = rem(hash, size)
      address = {size, partition}
      log = Map.get(acc, address, @empty_log)
      record = %{id: id, key: key, partition: partition, offset: log.count}

      Map.put(acc, address, %{
        count: log.count + 1,
        recent: Enum.take([record | log.recent], @window)
      })
    end)
  end

  @doc """
  Reconstrói os totais e a cauda de cada partição usando a periodicidade das chaves.
  O custo depende do número de partições, das chaves do ciclo e da janela visível.
  """
  @spec from_cycle(non_neg_integer(), nonempty_list(String.t())) :: t()
  def from_cycle(published, keys) do
    period = length(keys)
    cycles = div(published, period)
    remainder = rem(published, period)

    for size <- 1..3,
        {partition, slots} <- slots_by_partition(keys, size),
        into: %{} do
      count =
        cycles * length(slots) + Enum.count(slots, fn {position, _} -> position <= remainder end)

      recent =
        for offset <- (count - 1)..max(0, count - @window)//-1 do
          {position, key} = Enum.at(slots, rem(offset, length(slots)))
          id = div(offset, length(slots)) * period + position
          %{id: id, key: key, partition: partition, offset: offset}
        end

      {{size, partition}, %{count: count, recent: recent}}
    end
  end

  defp slots_by_partition(keys, size) do
    keys
    |> Enum.with_index(1)
    |> Enum.group_by(fn {key, _} -> rem(:erlang.crc32(key), size) end, fn {key, id} ->
      {id, key}
    end)
  end

  @doc "Partições, destinos atribuídos e até seis registros recentes na ordem do log."
  @spec describe(t(), 1..3, :shared | :independent) :: [partition()]
  def describe(logs, count, mode) do
    for partition <- 0..(count - 1) do
      log = Map.get(logs, {count, partition}, @empty_log)

      %{
        id: partition,
        count: log.count,
        records: Enum.reverse(log.recent),
        sides: sides(mode, partition)
      }
    end
  end

  defp sides(:independent, _partition), do: [:a, :b]
  defp sides(:shared, partition) when rem(partition, 2) == 0, do: [:a]
  defp sides(:shared, _partition), do: [:b]

  @spec newest([partition()]) :: [publication()]
  def newest(partitions) do
    partitions
    |> Enum.flat_map(& &1.records)
    |> Enum.sort_by(& &1.id)
    |> Enum.take(-@window)
  end
end
