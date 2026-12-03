defmodule BackendAtlas.Capacity.Model do
  @moduledoc """
  Experimento de vazão em janelas de um segundo virtual. O relógio e a
  persistência pertencem ao chamador. Cada janela admite um lote e só depois
  distribui os créditos de leitura entre filas, partições e observadores.
  """
  alias BackendAtlas.Capacity.{
    Fanout,
    Kafka,
    KafkaCapacity,
    Measurement,
    PublicationClock,
    Waiting
  }

  alias BackendAtlas.Lab.Catalog
  alias BackendAtlas.Messaging.State

  @cycle_length 4
  @peak_rate 100
  @defaults %{
    producer_rate: 10,
    arrival_pattern: :steady,
    consumer_rate: 2,
    workers: 2,
    partitions: 2,
    brokers: 3,
    replication_factor: 2,
    min_isr: 1,
    fetch_kib: 0,
    catchup_rate: 0,
    offline_brokers: [],
    routing: :balanced,
    online: true
  }
  defstruct config: @defaults,
            second: 0,
            published: 0,
            window_ids: [],
            arrival_history: [0],
            publication_clock: [],
            window_routing: :balanced,
            queue: %Measurement{},
            topics: %{},
            mongo: nil,
            redis: nil

  @type t :: %__MODULE__{}

  @spec new() :: t()
  def new, do: fresh(@defaults)

  @doc "Preserva o cenário configurado, zera o relógio e todas as medições."
  @spec reset(t()) :: t()
  def reset(%{config: c} = model) when not is_map_key(c, :min_isr),
    do: model |> upgrade() |> reset()

  def reset(model), do: fresh(model.config)

  defp fresh(config) do
    %__MODULE__{
      config: config,
      topics: Map.new(1..6, &{&1, Kafka.topology(Kafka.new(&1), config)}),
      mongo: Fanout.new(config.workers),
      redis: Fanout.new(config.workers)
    }
  end

  @spec configure(t(), term()) :: t()
  def configure(%{config: config} = model, command) when not is_map_key(config, :min_isr),
    do: model |> upgrade() |> configure(command)

  def configure(model, {key, value})
      when key in [:producer_rate, :consumer_rate] and value in 0..100,
      do: put_setting(model, key, value)

  def configure(model, {:catchup_rate, value}) when value in [0, 1, 2, 4, 8, 16, 32],
    do: put_setting(model, :catchup_rate, value)

  def configure(model, {:fetch_kib, value}) when value in [0, 1, 2, 4, 8, 16, 32, 64],
    do: put_setting(model, :fetch_kib, value)

  def configure(model, {:arrival_pattern, pattern}) when pattern in [:steady, :burst],
    do: put_setting(model, :arrival_pattern, pattern)

  def configure(model, {:workers, n}) when n in 1..4 do
    %{
      put_setting(model, :workers, n)
      | mongo: Fanout.resize(model.mongo, n),
        redis: Fanout.resize(model.redis, n)
    }
  end

  def configure(model, {:partitions, n}) when n in 1..6, do: put_setting(model, :partitions, n)

  def configure(%{config: %{offline_brokers: []} = c} = model, {:brokers, n}) when n in 1..3 do
    rf = min(c.replication_factor, n)

    update_cluster(
      model,
      %{c | brokers: n, replication_factor: rf, min_isr: min(c.min_isr, rf)},
      :place
    )
  end

  def configure(%{config: %{offline_brokers: []} = c} = model, {:replication_factor, n})
      when n in 1..c.brokers//1 do
    update_cluster(model, %{c | replication_factor: n, min_isr: min(c.min_isr, n)}, :place)
  end

  def configure(%{config: c} = model, {:min_isr, n}) when n in 1..c.replication_factor//1,
    do: put_setting(model, :min_isr, n)

  def configure(%{config: c} = model, {:broker_online, id, online})
      when id in 1..c.brokers//1 and is_boolean(online) do
    offline =
      if online, do: List.delete(c.offline_brokers, id), else: Enum.uniq([id | c.offline_brokers])

    update_cluster(model, %{c | offline_brokers: Enum.sort(offline)}, :elect)
  end

  def configure(model, {:routing, mode}) when mode in [:balanced, :hot],
    do: put_setting(model, :routing, mode)

  def configure(%{config: %{online: true}} = model, {:online, false}),
    do: %{put_setting(model, :online, false) | redis: Fanout.discard(model.redis)}

  def configure(model, {:online, enabled}) when is_boolean(enabled),
    do: put_setting(model, :online, enabled)

  def configure(model, _), do: model

  defp upgrade(model) do
    config = Map.merge(@defaults, model.config)

    update_cluster(
      model,
      %{config | replication_factor: 1},
      :place
    )
  end

  defp update_cluster(%{config: config} = model, config, _mode), do: model

  defp update_cluster(model, config, mode) do
    topics = Map.new(model.topics, fn {p, state} -> {p, Kafka.topology(state, config, mode)} end)
    %{model | config: config, topics: topics}
  end

  defp put_setting(model, key, value),
    do: %{model | config: Map.put(model.config, key, value)}

  @spec step(t()) :: t()
  def step(%{config: config} = model) when not is_map_key(config, :min_isr),
    do: model |> upgrade() |> step()

  def step(model) do
    config = model.config
    cycle = cycle_counts(config)
    n = next_count(cycle, model.second)
    published = model.published + n
    ids = (model.published + 1)..published//1
    rate = online_rate(config)
    available = model.queue.backlog + n
    served = min(available, rate * config.workers)

    next = %{
      model
      | second: model.second + 1,
        published: published,
        window_ids: Enum.to_list(ids),
        window_routing: config.routing,
        queue: Measurement.record(model.queue, available - served, served),
        topics:
          Map.new(model.topics, fn {p, topic} -> {p, Kafka.step(topic, ids, config, rate)} end),
        mongo: Fanout.step(model.mongo, n, rate, true),
        redis: Fanout.step(model.redis, n, rate, config.online)
    }

    clock =
      PublicationClock.record(
        Map.get(model, :publication_clock, []),
        next.second,
        model.published,
        published,
        cycle,
        config.routing,
        blocked_partitions(next.topics)
      )

    next
    |> Map.put(:publication_clock, clock)
    |> Map.put(:arrival_history, Measurement.append(Map.get(model, :arrival_history, []), n))
  end

  defp blocked_partitions(topics) do
    for {count, topic} <- topics,
        {p, log} <- topic.partitions,
        not log.window_writable,
        do: {p, count}
  end

  defp cycle_counts(%{arrival_pattern: :burst, producer_rate: rate}) do
    for slot <- 0..(@cycle_length - 1) do
      (rate * @cycle_length - slot * @peak_rate) |> max(0) |> min(@peak_rate)
    end
  end

  defp cycle_counts(config), do: List.duplicate(config.producer_rate, @cycle_length)
  defp next_count(cycle, second), do: Enum.at(cycle, rem(second, @cycle_length))

  defp online_rate(%{online: false}), do: 0
  defp online_rate(config), do: config.consumer_rate

  @spec view(t()) :: map()
  def view(%{config: config} = model) when not is_map_key(config, :min_isr),
    do: model |> upgrade() |> view()

  def view(model) do
    config = model.config
    topic = Map.fetch!(model.topics, config.partitions)
    partitions = Kafka.positions(topic, config)
    cycle = cycle_counts(config)

    ids =
      Enum.map(model.window_ids, fn id ->
        %{
          id: id,
          label: State.label(id),
          partition: Kafka.route(id, config.partitions, model.window_routing)
        }
      end)

    Map.merge(config, %{
      second: model.second,
      arrival_pattern: Map.get(config, :arrival_pattern, :steady),
      cycle_counts: cycle,
      next_arrivals: next_count(cycle, model.second),
      arrival_history: Map.get(model, :arrival_history, []),
      published: model.published,
      window_ids: ids,
      fetch_kib: Map.get(config, :fetch_kib, 0),
      catchup_rate: Map.get(config, :catchup_rate, 0),
      kafka_partitions: partitions,
      kafka_last_brokers: Kafka.last_brokers(partitions, config.brokers),
      kafka_last_fetch_kib: Map.get(topic, :window_fetch_kib, 0),
      kafka_brokers: Kafka.leaders(partitions, config),
      rows: rows(model, topic, partitions)
    })
  end

  defp rows(model, topic, partitions) do
    config = model.config
    count = config.workers
    rate = online_rate(config)
    active = if config.online, do: count, else: 0

    assigned =
      partitions
      |> Enum.filter(& &1.leader)
      |> Enum.uniq_by(& &1.worker)
      |> length()
      |> min(active)

    ceiling = rate * count
    %{ceiling: kafka_ceiling, sustainable: sustainable} = KafkaCapacity.limits(config, partitions)

    waits = wait_by_service(model, topic)

    [
      row(:sqs, :queue, model.queue, active, ceiling, ceiling, ceiling),
      row(:rabbitmq, :queue, model.queue, active, ceiling, ceiling, ceiling),
      row(
        :kafka,
        :partitioned,
        topic.measurement,
        assigned,
        kafka_ceiling,
        sustainable,
        kafka_ceiling
      )
      |> Map.merge(%{
        admitted: Enum.sum_by(partitions, & &1.arrived),
        admitted_history: Map.get(topic, :admitted_history, Map.get(model, :arrival_history, [])),
        rejected: Map.get(topic, :rejected, 0),
        total_rejected: Map.get(topic, :total_rejected, 0)
      }),
      fanout_row(:mongo, model.mongo, active, rate, ceiling),
      fanout_row(:redis, model.redis, active, rate, ceiling)
    ]
    |> Enum.map(&Map.put(&1, :waiting, Map.fetch!(waits, &1.id)))
  end

  defp wait_by_service(model, topic) do
    history = Map.get(model, :publication_clock, [])
    shared = waiting_for_stream(history, model.second, model.queue)
    count = map_size(topic.partitions)

    partitions =
      Enum.map(topic.partitions, fn {id, p} -> {{id, count}, p.backlog, p.consumed} end)

    %{
      sqs: shared,
      rabbitmq: shared,
      kafka: Waiting.measure(history, model.second, partitions),
      mongo: waiting_for_stream(history, model.second, model.mongo.measurement),
      redis: waiting_for_stream(history, model.second, model.redis.measurement)
    }
  end

  defp waiting_for_stream(history, second, measurement) do
    Waiting.measure(history, second, [{:all, measurement.backlog, measurement.consumed}])
  end

  defp fanout_row(id, stream, active, capacity, copies) do
    id
    |> row(:fanout, stream.measurement, active, capacity, capacity, copies)
    |> Map.merge(%{retired_copies: stream.retired_copies, available_backlog: hd(stream.pending)})
  end

  defp row(id, strategy, measurement, active, capacity, effective, copies) do
    Map.merge(Map.from_struct(measurement), %{
      id: id,
      consumed_history: Map.get(measurement, :consumed_history, []),
      name: Catalog.profile(id).name,
      strategy: strategy,
      capacity: capacity,
      effective_capacity: effective,
      copy_capacity: copies,
      active_workers: active
    })
  end
end
