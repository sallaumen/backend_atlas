defmodule BackendAtlas.Observatory.Consumer do
  @moduledoc "Uma fase por leitor e tick. Os callbacks distinguem falha do handler, perda da confirmação e queda."
  alias BackendAtlas.Observatory.{Delivery, Lane, Traffic}

  def advance(lane, %{linked: false}), do: lane

  def advance(lane, context) do
    lane = Lane.arrive(lane, context)
    Enum.reduce(1..context.workers, lane, &advance_reader(&2, &1, context))
  end

  defp advance_reader(lane, reader, context) do
    case Map.get(lane.jobs, reader) do
      nil -> Delivery.receive_next(lane, reader, context)
      %{phase: :effect} = item -> process(lane, reader, context, item)
      %{phase: :ack} = item -> confirm(lane, reader, context, item)
      %{phase: :reject} = item -> reject(lane, reader, context, item)
    end
  end

  defp process(lane, reader, context, item) do
    if Traffic.fault(context, item) == :before_effect do
      failure(lane, reader, context, %{item | failures: item.failures + 1})
    else
      apply_effect(lane, reader, context.tick, item)
    end
  end

  defp apply_effect(lane, reader, tick, item) do
    duplicate = item.effects > 0
    work = %{item | effects: item.effects + 1, phase: :ack}

    jobs =
      if lane.id == :redis,
        do: Map.delete(lane.jobs, reader),
        else: Map.put(lane.jobs, reader, work)

    detail =
      if duplicate,
        do: "O mesmo destino já aplicou este ID. Efeito duplicado.",
        else: "Primeiro efeito deste ID neste destino."

    dup_count = if duplicate, do: 1, else: 0

    %{lane | jobs: jobs, effects: lane.effects + 1, duplicates: lane.duplicates + dup_count}
    |> Lane.event(:effect, item.id, reader, tick, detail)
  end

  defp confirm(%{id: profile} = lane, reader, %{network_state: :retransmitting} = context, item)
       when profile != :mongo do
    Lane.event(
      lane,
      :delay,
      item.id,
      reader,
      context.tick,
      "O efeito já ocorreu; a confirmação aguarda a recuperação do enlace.",
      :reader
    )
  end

  defp confirm(%{id: :sqs} = lane, reader, %{tick: now}, %{lease: lease} = item)
       when now >= lease do
    lane
    |> Lane.release(reader)
    |> Lane.event(
      :failure,
      item.id,
      reader,
      now,
      "Visibilidade vencida durante o atraso. O consumidor abandonou o recibo e não concluiu DeleteMessage."
    )
    |> recover(item, reader, now)
  end

  defp confirm(lane, reader, context, item) do
    lane = Lane.release(lane, reader)

    if Traffic.fault(context, item) == :after_effect do
      lane
      |> Lane.event(
        :failure,
        item.id,
        reader,
        context.tick,
        interruption(lane.id)
      )
      |> recover(item, reader, context.tick)
    else
      Lane.event(lane, :ack, item.id, reader, context.tick, checkpoint(lane.id))
    end
  end

  defp interruption(:mongo),
    do: "O observador caiu após o efeito e antes de salvar o resume token."

  defp interruption(_profile), do: "O efeito já ocorreu. A confirmação não chegou ao serviço."

  defp checkpoint(:sqs), do: "DeleteMessage removeu o envelope da fila."
  defp checkpoint(:rabbitmq), do: "O broker recebeu basic.ack no canal da entrega."
  defp checkpoint(:kafka), do: "Commit da próxima posição desta partição."
  defp checkpoint(:mongo), do: "A aplicação salvou o resume token deste observador."

  defp failure(lane, reader, context, item) do
    lane =
      Lane.event(
        lane,
        :failure,
        item.id,
        reader,
        context.tick,
        "O handler falhou antes do efeito."
      )

    if lane.id == :rabbitmq do
      reject(lane, reader, context, item)
    else
      lane |> Lane.release(reader) |> recover(item, reader, context.tick)
    end
  end

  defp reject(lane, reader, %{network_state: :retransmitting} = context, item) do
    %{lane | jobs: Map.put(lane.jobs, reader, %{item | phase: :reject})}
    |> Lane.event(
      :delay,
      item.id,
      reader,
      context.tick,
      "A rejeição do worker aguarda a recuperação do enlace.",
      :reader
    )
  end

  defp reject(lane, reader, %{tick: tick}, item) do
    lane = Lane.release(lane, reader)

    if item.failures >= 2 do
      Lane.isolate(
        lane,
        item,
        reader,
        tick,
        "Segunda falha do handler. basic.reject com requeue=false; o DLX roteou para a fila de falhas."
      )
    else
      recover(lane, item, reader, tick)
    end
  end

  def recover(%{id: :redis} = lane, item, reader, tick),
    do:
      Lane.loss(
        lane,
        item,
        reader,
        tick,
        "A cópia local saiu antes do efeito. Pub/Sub não tem replay."
      )

  def recover(lane, item, reader, tick) do
    ready = if lane.id == :sqs, do: max(tick + 1, item.lease), else: tick + 1

    lane
    |> Lane.requeue(%{item | ready: ready})
    |> Lane.event(:retry, item.id, reader, tick, recovery(lane.id))
  end

  defp recovery(:sqs), do: "Sem DeleteMessage: aguarda o prazo de visibilidade do envelope."
  defp recovery(:rabbitmq), do: "Entrega sem confirmação voltou à fila de trabalho."
  defp recovery(:kafka), do: "A aplicação retoma a partição a partir do progresso confirmado."

  defp recovery(:mongo),
    do: "A aplicação reabre o cursor com o último token salvo; o histórico está disponível."
end
