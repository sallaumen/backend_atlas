defmodule BackendAtlas.Capacity.Kafka do
  @moduledoc """
  Grupo clássico de consumidores. Cada crédito lê um offset em uma partição
  atribuída. O polling gira após a última leitura para preservar a vez das
  outras partições mesmo com uma cota pequena e uma partição congestionada.
  """
  alias BackendAtlas.Capacity.{KafkaFetch, KafkaReplicas, Measurement}
  alias BackendAtlas.Observatory.KafkaRouting

  defstruct partitions: %{},
            last_read: %{},
            measurement: %Measurement{},
            admitted_history: [0],
            rejected: 0,
            total_rejected: 0,
            poll_start: 0,
            fetch_plan: nil

  def new(count) do
    states =
      Map.new(
        0..(count - 1),
        &{&1, %{backlog: 0, arrived: 0, consumed: 0, offset: 0, window_worker: nil}}
      )

    %__MODULE__{partitions: states}
  end

  def route(_id, _count, :hot), do: 0
  def route(id, count, :balanced), do: KafkaRouting.partition(id, count)

  def topology(state, config, mode \\ :elect) do
    partitions =
      Map.new(state.partitions, fn {p, log} ->
        log_end = log.offset + log.backlog

        replicas =
          case {mode, Map.get(log, :replica_set)} do
            {:elect, %KafkaReplicas{} = set} -> KafkaReplicas.elect(set, config, log_end)
            _ -> KafkaReplicas.place(p, config, log_end)
          end

        {p, Map.put(log, :replica_set, replicas)}
      end)

    %{state | partitions: partitions}
  end

  def step(state, ids, config, rate) when not is_map_key(config, :min_isr),
    do: step(state, ids, Map.merge(legacy_config(config.workers, config.brokers), config), rate)

  def step(%{partitions: %{0 => first}} = state, ids, config, rate)
      when not is_map_key(first, :replica_set),
      do: state |> topology(config) |> step(ids, config, rate)

  def step(state, ids, config, rate) do
    count = map_size(state.partitions)
    offered = Enum.frequencies_by(ids, &route(&1, count, config.routing))

    fresh =
      Map.new(state.partitions, fn {p, log} ->
        offered_here = Map.get(offered, p, 0)
        admitted = KafkaReplicas.writable?(log.replica_set, config.min_isr)
        arrived = if admitted, do: offered_here, else: 0
        log_end = log.offset + log.backlog + arrived

        log =
          Map.merge(log, %{
            backlog: log.backlog + arrived,
            arrived: arrived,
            rejected: offered_here - arrived,
            window_writable: admitted,
            window_leader: log.replica_set.leader,
            replica_set: KafkaReplicas.replicate(log.replica_set, config, log_end),
            consumed: 0,
            window_worker: owner(p, config.workers)
          })

        {p, log}
      end)

    layout = %{partitions: count, workers: config.workers}

    first = Map.get(state, :poll_start, 0)
    limit = Map.get(config, :fetch_kib, 0)

    {logs, cursors, plan} =
      if limit > 0 do
        KafkaFetch.allocate(
          fresh,
          layout,
          state.last_read,
          first,
          rate,
          limit,
          Map.get(state, :fetch_plan)
        )
      else
        {logs, cursors} = unlimited_read(fresh, layout, state.last_read, rate)
        {logs, cursors, nil}
      end

    totals = Map.values(logs)

    measurement =
      Measurement.record(
        state.measurement,
        Enum.sum_by(totals, & &1.backlog),
        Enum.sum_by(totals, & &1.consumed)
      )

    rejected = Enum.sum_by(totals, & &1.rejected)

    Map.merge(state, %{
      partitions: logs,
      last_read: cursors,
      poll_start: first + 1,
      fetch_plan: plan,
      window_fetch_kib: limit,
      measurement: measurement,
      rejected: rejected,
      total_rejected: Map.get(state, :total_rejected, 0) + rejected,
      admitted_history:
        Measurement.append(
          Map.get(state, :admitted_history, []),
          Enum.sum_by(totals, & &1.arrived)
        )
    })
  end

  defp unlimited_read(fresh, layout, previous, rate) do
    Enum.reduce(1..min(layout.partitions, layout.workers), {fresh, %{}}, fn reader,
                                                                            {logs, cursors} ->
      assigned =
        KafkaRouting.assigned(reader, layout)
        |> Enum.filter(&Map.fetch!(fresh, &1).replica_set.leader)

      cursor = Map.get(previous, reader, -1)
      {logs, cursor} = read(logs, KafkaRouting.poll_order(assigned, cursor), rate, cursor)
      {logs, Map.put(cursors, reader, cursor)}
    end)
  end

  defp read(logs, _, 0, cursor), do: {logs, cursor}

  defp read(logs, order, credits, cursor) do
    case Enum.split_while(order, &(Map.fetch!(logs, &1).backlog == 0)) do
      {_, []} ->
        {logs, cursor}

      {skipped, [p | next]} ->
        log = Map.fetch!(logs, p)

        logs =
          Map.put(logs, p, %{
            log
            | consumed: log.consumed + 1,
              backlog: log.backlog - 1,
              offset: log.offset + 1
          })

        read(logs, next ++ skipped ++ [p], credits - 1, p)
    end
  end

  def sustainable(_count, _workers, rate, :hot), do: rate

  def sustainable(count, workers, rate, :balanced) do
    busiest = div(count + workers - 1, workers)
    numerator = count * rate

    if rem(numerator, busiest) == 0,
      do: div(numerator, busiest),
      else: Float.round(numerator / busiest, 2)
  end

  # Salas abertas na versão anterior ainda podem projetar uma janela no hot reload.
  def positions(state, workers, brokers), do: positions(state, legacy_config(workers, brokers))

  defp legacy_config(workers, brokers),
    do: %{
      workers: workers,
      brokers: brokers,
      replication_factor: 1,
      min_isr: 1,
      offline_brokers: []
    }

  def positions(%{partitions: %{0 => first}} = state, config)
      when not is_map_key(first, :replica_set),
      do: state |> topology(config) |> positions(config)

  def positions(state, config) do
    state.partitions
    |> Enum.sort_by(&elem(&1, 0))
    |> Enum.map(fn {p, log} ->
      set = log.replica_set

      Map.merge(log, %{
        id: p,
        broker: set.leader || hd(set.members),
        leader: set.leader,
        replicas: set.members,
        replica_ends: set.ends,
        isr: set.isr,
        writable: KafkaReplicas.writable?(set, config.min_isr),
        rejected: Map.get(log, :rejected, 0),
        window_writable: Map.get(log, :window_writable, true),
        worker: owner(p, config.workers)
      })
    end)
  end

  defp owner(partition, workers), do: rem(partition, workers) + 1

  def last_brokers(partitions, brokers) do
    # Ao diminuir o cluster, os líderes que saíram ainda podem ter servido a
    # janela fechada. São linhas históricas sem controles de disponibilidade.
    contribution = Enum.group_by(partitions, &Map.get(&1, :window_leader, &1.broker))
    removed = Enum.filter(Map.keys(contribution), &(is_integer(&1) and &1 > brokers))

    for id <- Enum.to_list(1..brokers) ++ Enum.sort(removed) do
      served = Map.get(contribution, id, [])

      %{
        id: id,
        removed: id > brokers,
        consumed: Enum.sum_by(served, & &1.consumed),
        arrived: Enum.sum_by(served, & &1.arrived)
      }
    end
  end

  def leaders(partitions, brokers) when is_integer(brokers),
    do: leaders(partitions, legacy_config(1, brokers))

  def leaders(partitions, config) do
    for id <- 1..config.brokers do
      owned = Enum.filter(partitions, &(Map.get(&1, :leader, &1.broker) == id))
      last_window = Enum.filter(partitions, &(Map.get(&1, :window_leader, &1.broker) == id))

      %{
        id: id,
        online: id not in config.offline_brokers,
        partitions: Enum.map(owned, & &1.id),
        arrived: Enum.sum_by(last_window, & &1.arrived),
        consumed: Enum.sum_by(last_window, & &1.consumed),
        backlog: Enum.sum_by(owned, & &1.backlog)
      }
    end
  end
end
