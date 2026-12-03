defmodule BackendAtlas.Capacity.KafkaCapacity do
  @moduledoc """
  Limites do grupo clássico determinados pela atribuição, pelos leitores e pela
  cota de fetch em cada líder. A leitura e a projeção usam a mesma função.
  """
  alias BackendAtlas.Capacity.{Kafka, KafkaFetch}

  def limits(config, parts) do
    rate = if config.online, do: config.consumer_rate, else: 0
    routed = if config.routing == :hot, do: Enum.take(parts, 1), else: parts
    quota = Map.get(config, :fetch_kib, 0)
    expected = Kafka.sustainable(config.partitions, config.workers, rate, config.routing)

    sustainable =
      if Enum.all?(routed, & &1.writable),
        do: KafkaFetch.sustainable(routed, expected, quota),
        else: 0

    %{ceiling: KafkaFetch.ceiling(parts, rate, quota), sustainable: sustainable}
  end

  @doc "Três colocações novas com todos os brokers ligados e as cópias em dia."
  def placements(config) do
    for brokers <- 1..3 do
      rf = min(config.replication_factor, brokers)
      min_isr = min(config.min_isr, rf)

      layout = %{
        config
        | brokers: brokers,
          replication_factor: rf,
          min_isr: min_isr,
          offline_brokers: []
      }

      parts =
        config.partitions
        |> Kafka.new()
        |> Kafka.topology(layout, :place)
        |> Kafka.positions(layout)

      routed = if layout.routing == :hot, do: Enum.take(parts, 1), else: parts

      distribution = Enum.frequencies_by(routed, & &1.leader)

      limits(layout, parts)
      |> Map.merge(%{
        brokers: brokers,
        rf: rf,
        min_isr: min_isr,
        tolerance: rf - min_isr,
        leaders: map_size(distribution),
        keys_per_broker: Enum.map(1..brokers, &Map.get(distribution, &1, 0))
      })
    end
  end
end
