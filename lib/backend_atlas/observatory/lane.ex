defmodule BackendAtlas.Observatory.Lane do
  @moduledoc "Trabalho pendente, leitores, fila de falhas e últimas observações de um serviço."
  alias BackendAtlas.Messaging.State
  alias BackendAtlas.Observatory.Trace

  @window 24
  defstruct [
    :id,
    pending: [],
    jobs: %{},
    last_partition: %{},
    dead: [],
    recent: [],
    trace: %Trace{},
    serial: 0,
    delivered: 0,
    effects: 0,
    retries: 0,
    lost: 0,
    duplicates: 0,
    retired: 0
  ]

  def new(id), do: %__MODULE__{id: id}

  def outstanding(lane), do: length(lane.pending) + map_size(lane.jobs) + length(lane.dead)

  def publish(lane, context, %{id: id, partition: partition}, poison) do
    lane =
      lane
      |> Map.put(:trace, Trace.admit(trace(lane), id, poison))
      |> event(:publish, id, nil, context.tick, "Publicação aceita.")

    targets = targets(lane.id, context, partition)

    Enum.reduce(targets, lane, fn target, acc ->
      item = %{
        id: id,
        target: target,
        poison: poison,
        in_transit: lane.id == :redis and context.network_state == :retransmitting,
        tries: 0,
        failures: 0,
        effects: 0,
        ready: context.tick,
        lease: 0,
        generation: 1,
        phase: :effect
      }

      accept(acc, item, target, context)
    end)
  end

  defp accept(%{id: :redis} = lane, item, target, %{linked: false} = context) do
    loss(
      lane,
      item,
      target,
      context.tick,
      "A assinatura estava desconectada durante o push.",
      :channel
    )
  end

  defp accept(lane, %{in_transit: true} = item, target, context) do
    %{lane | pending: lane.pending ++ [item]}
    |> event(
      :delay,
      item.id,
      target,
      context.tick,
      "O push está no enlace; ainda não entrou no buffer local.",
      :channel
    )
  end

  defp accept(lane, item, _target, _context), do: %{lane | pending: lane.pending ++ [item]}

  def arrive(%{id: :redis} = lane, %{network_state: :online}),
    do: %{lane | pending: Enum.map(lane.pending, &%{&1 | in_transit: false})}

  def arrive(lane, _context), do: lane

  def poisoned?(lane),
    do:
      Enum.any?(lane.pending, & &1.poison) or Enum.any?(lane.dead, & &1.poison) or
        Enum.any?(lane.jobs, fn {_reader, item} -> item.poison end)

  defp targets(profile, context, _id) when profile in [:mongo, :redis], do: 1..context.workers
  defp targets(:kafka, _context, partition), do: [partition]
  defp targets(_profile, _context, _id), do: [0]

  # Ensaios em memória podem ter sido iniciados antes da introdução da trilha.
  def trace(lane), do: Map.get(lane, :trace, %Trace{})
  def watch_next(lane), do: Map.put(lane, :trace, %{trace(lane) | next: true})

  def release(lane, reader), do: %{lane | jobs: Map.delete(lane.jobs, reader)}

  def event(lane, phase, id, reader, tick, detail, origin \\ nil) do
    serial = lane.serial + 1

    entry = %{
      seq: serial,
      phase: phase,
      id: if(id, do: State.label(id)),
      reader: reader,
      tick: tick,
      detail: detail,
      origin: origin
    }

    lane
    |> Map.put(:trace, Trace.record(trace(lane), id, entry))
    |> Map.merge(%{serial: serial, recent: Enum.take([entry | lane.recent], @window)})
  end

  def requeue(%{id: profile} = lane, item) when profile in [:kafka, :mongo] do
    # A tentativa retorna à frente do próximo registro do mesmo cursor/partição.
    {ahead, behind} = Enum.split_while(lane.pending, &(&1.target != item.target))
    %{lane | pending: ahead ++ [item | behind]}
  end

  def requeue(lane, item), do: %{lane | pending: lane.pending ++ [item]}

  def isolate(lane, item, reader, tick, detail) do
    %{lane | dead: lane.dead ++ [item]} |> event(:isolate, item.id, reader, tick, detail)
  end

  def loss(lane, item, reader, tick, reason, origin \\ :reader) do
    %{lane | lost: lane.lost + 1} |> event(:lost, item.id, reader, tick, reason, origin)
  end

  def redrive(%{id: profile} = lane, tick) when profile in [:rabbitmq, :sqs],
    do: Enum.reduce(lane.dead, %{lane | dead: []}, &return_to_source(&2, &1, tick))

  def redrive(lane, _tick), do: lane

  def redrive(%{id: profile} = lane, tick, id, generation) when profile in [:rabbitmq, :sqs] do
    case Enum.find(lane.dead, &(&1.id == id and &1.generation == generation)) do
      nil -> lane
      item -> return_to_source(%{lane | dead: List.delete(lane.dead, item)}, item, tick)
    end
  end

  def redrive(lane, _tick, _id, _generation), do: lane

  defp return_to_source(lane, item, tick) do
    new = %{
      item
      | tries: 0,
        failures: 0,
        lease: 0,
        ready: tick,
        generation: item.generation + 1
    }

    %{lane | pending: lane.pending ++ [new]}
    |> event(:redrive, item.id, nil, tick, redrive_detail(lane.id, new))
  end

  defp redrive_detail(:sqs, item),
    do:
      "Redrive direto para SQS. Novo envelope sqs-#{State.label(item.id)}.#{item.generation}; chave de negócio preservada."

  defp redrive_detail(:rabbitmq, _item),
    do:
      "Republicação na origem com roteamento e publisher confirm, seguida de ACK na fila de falhas."

  def repair(lane) do
    fix = fn item -> %{item | poison: false} end

    %{
      lane
      | pending: Enum.map(lane.pending, fix),
        dead: Enum.map(lane.dead, fix),
        jobs: Map.new(lane.jobs, fn {reader, item} -> {reader, fix.(item)} end)
    }
  end
end
