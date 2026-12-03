defmodule BackendAtlas.Observatory.Delivery do
  @moduledoc "Polling, atribuição e transferência de uma mensagem a um único handler."
  alias BackendAtlas.Observatory.{KafkaRouting, Lane}

  def receive_next(%{id: profile} = lane, _reader, %{network_state: :retransmitting})
      when profile != :redis,
      do: lane

  def receive_next(lane, reader, context),
    do: dispatch(lane, reader, context, candidate(lane, reader, context))

  defp candidate(%{id: :kafka} = lane, reader, context) do
    last = Map.get(lane.last_partition, reader, -1)

    reader
    |> KafkaRouting.assigned(context)
    |> KafkaRouting.poll_order(last)
    |> Enum.find_value(fn partition ->
      ready?(Enum.find(lane.pending, &(&1.target == partition)), context.tick)
    end)
  end

  defp candidate(%{id: id} = lane, reader, context) when id in [:mongo, :redis],
    do: ready?(Enum.find(lane.pending, &(&1.target == reader)), context.tick)

  defp candidate(lane, _reader, context), do: Enum.find(lane.pending, &(&1.ready <= context.tick))
  defp ready?(%{in_transit: true}, _tick), do: nil
  defp ready?(%{ready: at} = item, tick) when at <= tick, do: item
  defp ready?(_item, _tick), do: nil

  defp dispatch(lane, _reader, _context, nil), do: lane

  defp dispatch(%{id: :sqs} = lane, reader, context, %{tries: tries} = item) when tries >= 2 do
    %{lane | pending: List.delete(lane.pending, item)}
    |> Lane.isolate(
      item,
      reader,
      context.tick,
      "maxReceiveCount=2. Uma nova leitura após o fim da visibilidade levou o envelope à DLQ."
    )
  end

  defp dispatch(lane, reader, context, item) do
    retry_count = if item.tries > 0, do: 1, else: 0
    work = %{item | tries: item.tries + 1, phase: :effect, lease: context.tick + 3}

    lane = %{
      lane
      | pending: List.delete(lane.pending, item),
        delivered: lane.delivered + 1,
        retries: lane.retries + retry_count,
        jobs: Map.put(lane.jobs, reader, work),
        last_partition: Map.put(lane.last_partition, reader, item.target)
    }

    Lane.event(lane, :deliver, item.id, reader, context.tick, delivery(lane.id, work))
  end

  defp delivery(:kafka, work),
    do: "Leitor do grupo assumiu P#{work.target}, tentativa #{work.tries}."

  defp delivery(:redis, _work), do: "O handler recebeu a cópia do buffer local do assinante."

  defp delivery(:mongo, work),
    do: "Cursor independente entregou a mudança, tentativa #{work.tries}."

  defp delivery(:sqs, work),
    do: "Recepção #{work.tries} deste envelope. Visibilidade termina em t=#{work.lease}."

  defp delivery(:rabbitmq, work), do: "Entrega #{work.tries} com ACK manual e prefetch 1."
end
