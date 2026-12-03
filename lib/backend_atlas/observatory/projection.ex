defmodule BackendAtlas.Observatory.Projection do
  @moduledoc "Leitura comparável de trabalho e capacidade nos cinco perfis da mesa."
  alias BackendAtlas.Lab.Catalog
  alias BackendAtlas.Messaging.State
  alias BackendAtlas.Observatory.{KafkaRouting, Lane, Trace}

  @policies %{
    sqs: {"Fila SQS", "DLQ SQS após duas recepções sem exclusão."},
    rabbitmq: {"Fila AMQP", "Segunda falha do handler → rejeição → DLX → fila de falhas."},
    kafka: {"Partições", "Sem DLT nesta aplicação. O grupo repete o registro da partição."},
    mongo: {"Oplog", "Sem DLQ neste observador. Cada cursor tenta a mudança novamente."},
    redis: {"Canal", "Sem DLQ ou replay. A perda de uma cópia é definitiva para a assinatura."}
  }

  def row(lane, context) do
    profile = Catalog.profile(lane.id)
    {storage, policy} = Map.fetch!(@policies, lane.id)

    capacity =
      if lane.id == :kafka, do: min(context.workers, context.partitions), else: context.workers

    readers = Enum.map(1..context.workers, &reader(lane, context, capacity, &1))

    %{
      id: lane.id,
      name: profile.name,
      storage: storage,
      strength: profile.strength,
      tradeoff: profile.tradeoff,
      dlq_policy: policy,
      capacity: capacity,
      readers: readers,
      queued: length(lane.pending),
      inflight: map_size(lane.jobs),
      delivered: lane.delivered,
      effects: lane.effects,
      retries: lane.retries,
      lost: lane.lost,
      isolated: length(lane.dead),
      duplicates: lane.duplicates,
      retired: lane.retired,
      recent: lane.recent,
      trace: trace_view(lane),
      dlq: Enum.map(lane.dead, &State.label(&1.id)),
      quarantine: Enum.map(lane.dead, &quarantined/1)
    }
  end

  defp quarantined(item) do
    item
    |> Map.take([:id, :tries, :failures, :generation, :poison])
    |> Map.put(:label, State.label(item.id))
  end

  defp trace_view(lane) do
    trace = Lane.trace(lane)
    events = Trace.events(trace)
    counts = Trace.phase_counts(trace)

    %{
      label: if(trace.id, do: State.label(trace.id)),
      next: trace.next,
      poisoned_at_entry: trace.poisoned_at_entry,
      events: events,
      count: trace.count,
      phase_counts: counts,
      partial_counts: Enum.sum(Map.values(counts)) != trace.count,
      omitted: trace.count - length(events),
      queued: Enum.count(lane.pending, &(&1.id == trace.id)),
      processing: Enum.count(lane.jobs, fn {_reader, item} -> item.id == trace.id end),
      isolated: Enum.any?(lane.dead, &(&1.id == trace.id))
    }
  end

  defp reader(lane, context, capacity, id) do
    work = Map.get(lane.jobs, id)

    status =
      cond do
        id > capacity -> :unassigned
        not context.linked -> :offline
        work -> :busy
        true -> :idle
      end

    %{
      id: id,
      active: status in [:busy, :idle],
      partitions: if(lane.id == :kafka, do: KafkaRouting.assigned(id, context), else: []),
      status: status,
      message: if(work, do: State.label(work.id))
    }
  end
end
