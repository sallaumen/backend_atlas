defmodule BackendAtlasWeb.ProtocolReading do
  @moduledoc """
  Projeta as leituras efetivamente disponíveis nas bancadas de protocolo.
  As unidades e o período acompanham cada medida. A sonda SQS representa
  um único ID. Bancadas ainda fechadas não contribuem com leituras zero.
  """
  alias BackendAtlas.Capacity.{MongoLab, RabbitLab}
  alias BackendAtlas.Messaging.State

  @services [:kafka, :rabbitmq, :sqs, :mongo, :redis]

  def all(view) do
    studies = view[:studies] || %{}

    Map.new(@services, fn service ->
      study = Map.get(studies, service)
      current = reading(service, study, view)
      {service, current && Map.put(current, :note, secondary(service, study))}
    end)
  end

  defp secondary(:rabbitmq, %{dlx: %{destination: status} = dlx}) when status != :available do
    reason = if status == :unbound, do: "sem binding", else: "sem quórum no destino"
    "DLX #{reason} · #{dlx.pending} retidos no caminho protegido"
  end

  defp secondary(:redis, %{output: %{open: false} = socket}),
    do: "Sonda de socket fechada · #{socket.server_discard} notificações descartadas na saída"

  defp secondary(:sqs, %{fifo: %{cases: cases, selected: selected, second: now}}) do
    group = cases[selected].groups.a

    case group.lease do
      %{until: deadline} when deadline > now ->
        "FIFO · cabeça de A invisível até t+#{deadline} s"

      _ ->
        nil
    end
  end

  defp secondary(_, _), do: nil

  defp reading(:kafka, _, %{kafka_partitions: parts} = room) do
    total = length(parts)
    leaders = Enum.count(parts, &Map.get(&1, :leader, &1[:broker]))
    writable = Enum.count(parts, &Map.get(&1, :writable, true))
    rejected = Enum.sum_by(parts, &Map.get(&1, :rejected, 0))

    status =
      cond do
        leaders < total -> {:alert, "Há partições sem líder"}
        writable < total -> {:alert, "Escrita limitada pelo ISR"}
        room[:offline_brokers] not in [nil, []] -> {:warn, "Cluster com broker desligado"}
        true -> {:ok, "Partições disponíveis"}
      end

    snapshot(status, "Estado do tópico", [
      {:leaders, "Com líder agora", ratio(leaders, total)},
      {:writable, "Graváveis agora", ratio(writable, total)},
      {:rejected, "Recusas em 1 s", rejected}
    ])
  end

  defp reading(_service, nil, _view), do: nil

  defp reading(:rabbitmq, lab, _) do
    state = RabbitLab.view(lab)
    connected = Enum.count(state.readers, & &1.online)

    status =
      cond do
        !state.majority -> {:alert, "Fila sem quórum"}
        connected == 0 -> {:alert, "Todos os consumidores desconectados"}
        connected < length(state.readers) -> {:warn, "Consumidor desconectado"}
        lab.mode == :manual and lab.hold -> {:warn, "ACKs manuais retidos"}
        true -> {:ok, "Fila com quórum"}
      end

    snapshot(status, "#{state.replica_count}/3 réplicas ligadas", [
      {:producer_wait, "Ofertas no produtor", lab.publisher_wait},
      {:ready, "Cópias prontas", state.ready},
      {:unacked, "Sem ACK de consumo", state.unacked}
    ])
  end

  defp reading(:sqs, lab, _) do
    status =
      cond do
        lab.subscription == :denied -> {:alert, "Entrega SNS sem permissão"}
        !lab.online -> {:warn, "Consumidores desconectados"}
        lab.handler == :broken -> {:warn, "Falha de handler ativa"}
        lab.status in [:sqs_dlq, :sns_dlq] -> {:warn, "Amostra na DLQ"}
        is_nil(lab.sample) -> {:waiting, "Aguardando o próximo ID"}
        true -> {:ok, sqs_status(lab.status)}
      end

    if lab.sample do
      sample = "Somente #{State.label(lab.sample)}"

      scope =
        if elem(status, 1) == sqs_status(lab.status),
          do: sample,
          else: "#{sample} · #{sqs_status(lab.status)}"

      snapshot(status, scope, [
        {:receives, "Recepções do ID", lab.receives},
        {:effects, "Efeitos do ID", lab.effects},
        {:deletes, "Exclusões válidas", lab.deletes}
      ])
    else
      snapshot(status, "Sonda de um único ID", [])
    end
  end

  defp reading(:mongo, lab, _) do
    cursors = Map.values(lab.cursors)
    live = Enum.count(cursors, &(&1.status == :live))

    status =
      cond do
        Enum.any?(cursors, &(&1.status == :lost)) ->
          {:alert, "Retomada sem histórico"}

        Enum.any?(cursors, &(&1[:invalidate] && !MongoLab.token_valid?(lab, &1))) ->
          {:alert, "Token de invalidate fora do oplog"}

        Enum.any?(cursors, &(&1.status == :invalidated)) ->
          {:warn, "Stream fechado por invalidate"}

        Enum.any?(
          cursors,
          &(&1.status == :offline and not MongoLab.token_valid?(lab, &1.checkpoint))
        ) ->
          {:alert, "Token fora do oplog"}

        live < length(cursors) ->
          {:warn, "Cursor desconectado"}

        true ->
          {:ok, "Cursores em leitura"}
      end

    snapshot(status, "Cursores atuais da coleção", [
      {:live, "Em leitura agora", ratio(live, length(cursors))},
      {:lag, "Distância máxima do checkpoint em IDs",
       Enum.reduce(cursors, 0, &max(lab.head - &1.checkpoint, &2))},
      {:duplicates, "Efeitos repetidos", Enum.sum_by(cursors, & &1.duplicates)}
    ])
  end

  defp reading(:redis, lab, _) do
    clients = Map.values(lab.clients)
    online = Enum.count(clients, &(lab.online and &1.connected))

    status =
      cond do
        online == 0 -> {:alert, "Nenhum assinante conectado"}
        online < length(clients) -> {:warn, "Assinante desconectado"}
        true -> {:ok, "Assinantes conectados"}
      end

    snapshot(status, "Notificações · #{ratio(online, length(clients))} assinantes conectados", [
      {:received, "Recebidas em 1 s", last_window(lab, clients, :last_received)},
      {:handled, "Tratadas em 1 s", last_window(lab, clients, :last_handled)},
      {:pending, "Em memória agora", Enum.sum_by(clients, & &1.pending)}
    ])
  end

  defp snapshot({level, status}, scope, metrics),
    do: %{level: level, status: status, scope: scope, metrics: metrics}

  defp last_window(%{start: since, second: now}, _clients, _key) when now == since, do: nil
  defp last_window(_lab, clients, key), do: Enum.sum_by(clients, &Map.fetch!(&1, key))

  defp ratio(n, total), do: "#{n}/#{total}"
  defp sqs_status(:waiting), do: "Aguardando publicação"
  defp sqs_status(:visible), do: "Visível na fila"
  defp sqs_status(:inflight), do: "Janela de visibilidade aberta"
  defp sqs_status(:deleted), do: "Cópia excluída"
  defp sqs_status(:sqs_dlq), do: "DLQ da fila SQS"
  defp sqs_status(:sns_dlq), do: "DLQ da assinatura SNS"
end
