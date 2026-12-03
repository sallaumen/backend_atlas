defmodule BackendAtlas.Messaging.Transport do
  @moduledoc """
  Regras de roteamento, recuperação e progresso de cada perfil. Cada chamada
  escolhe uma interleaving possível, com um único handler e uma única assinatura.
  """
  alias BackendAtlas.Messaging.{DeadLetter, Retention, State}

  @sqs_max_receives 2
  @rabbit_max_failures 2

  @spec publish(State.t(), String.t()) :: State.t()
  def publish(state, payload) do
    state = State.append(state, payload)
    id = state.sequence

    state
    |> State.note(:publish, "Publicado · #{State.label(id)}", payload, id)
    |> route(id)
  end

  defp route(%{profile: :redis, online: true} = state, id) do
    state = %{state | inbox: :queue.in(id, state.inbox)}

    state
    |> State.update_entry(id, &%{&1 | stored: false})
    |> State.record_delivery(id, "Push para o buffer volátil do assinante conectado.")
  end

  defp route(%{profile: :redis} = state, id),
    do: discard(state, id, "Nenhum assinante conectado. O canal não guarda uma cópia.")

  defp route(%{profile: :rabbitmq, bound: false} = state, id),
    do:
      discard(
        state,
        id,
        "Sem binding, mandatory=false e sem alternate exchange. O exchange descartou a publicação."
      )

  defp route(state, id),
    do:
      State.note(
        state,
        :stored,
        "Armazenado · #{State.label(id)}",
        storage_detail(state.profile, id),
        id
      )

  defp storage_detail(:sqs, _), do: "SNS encaminhou à fila SQS Standard já inscrita."
  defp storage_detail(:rabbitmq, _), do: "A routing key corresponde ao binding da fila durável."
  defp storage_detail(:kafka, id), do: "Registro anexado à partição 0 no offset #{id - 1}."

  defp storage_detail(:mongo, _),
    do: "Escrita confirmada pela maioria na coleção observada; mudança disponível no oplog."

  defp discard(state, id, detail) do
    state
    |> State.update_entry(id, &%{&1 | stored: false})
    |> State.note(:missed, "Sem destino · #{State.label(id)}", detail, id)
  end

  @spec eligible?(State.t(), State.entry()) :: boolean()
  def eligible?(_state, %{stored: false}), do: false
  def eligible?(%{profile: :sqs} = state, entry), do: entry.visible_at <= state.clock
  def eligible?(%{handler: %{id: id}}, %{id: id}), do: false
  def eligible?(%{profile: :kafka} = state, entry), do: entry.id > state.position

  def eligible?(%{profile: :mongo} = state, entry),
    do: entry.id > state.saved and not state.blocked

  def eligible?(%{profile: :rabbitmq}, _), do: true
  def eligible?(_state, _entry), do: false

  @spec receive_next(State.t()) :: State.t()
  def receive_next(%{blocked: true} = state), do: history_lost(state)

  def receive_next(%{profile: :mongo} = state) do
    if state.clock - state.read_at >= Retention.window(),
      do: history_lost(state),
      else: next_stored(state)
  end

  def receive_next(%{profile: :redis} = state) do
    case :queue.out(state.inbox) do
      {:empty, _} ->
        empty(state)

      {{:value, id}, inbox} ->
        %{state | inbox: inbox}
        |> State.start_work(id)
        |> State.note(
          :handler,
          "Handler abriu #{State.label(id)}",
          "O push já chegou ao cliente; o handler lê o buffer local.",
          id
        )
    end
  end

  def receive_next(state), do: next_stored(state)

  defp next_stored(state) do
    state = reset_offset_if_needed(state)

    state.entries
    |> Map.values()
    |> Enum.filter(&eligible?(state, &1))
    |> Enum.min_by(&Map.get(&1, :enqueue_order, &1.id), fn -> nil end)
    |> deliver_next(state)
  end

  defp deliver_next(nil, %{profile: :mongo} = state), do: empty(%{state | read_at: state.clock})
  defp deliver_next(nil, state), do: empty(state)

  defp deliver_next(%{receives: count} = entry, %{profile: :sqs, dlq_enabled: true} = state)
       when count >= @sqs_max_receives do
    DeadLetter.isolate(state, entry.id)
  end

  defp deliver_next(entry, state) do
    state
    |> prepare_delivery(entry)
    |> State.record_delivery(entry.id, delivery_detail(state.profile, entry.id))
    |> State.start_work(entry.id)
  end

  defp prepare_delivery(%{profile: :sqs} = state, entry),
    do:
      State.update_entry(
        state,
        entry.id,
        &%{&1 | visible_at: state.clock + Retention.visibility()}
      )

  defp prepare_delivery(%{profile: :kafka} = state, entry), do: %{state | position: entry.id}
  defp prepare_delivery(%{profile: :mongo} = state, entry), do: %{state | read_at: entry.born}
  defp prepare_delivery(state, _entry), do: state

  defp delivery_detail(:sqs, _),
    do: "ReceiveMessage emitiu recibo; a mensagem fica invisível por 2 unidades."

  defp delivery_detail(:rabbitmq, _),
    do: "Entrega ao consumidor com prefetch 1; o canal aguarda basic.ack."

  defp delivery_detail(:kafka, id),
    do: "Poll retornou o offset #{id - 1}. O grupo ainda não confirmou a próxima posição."

  defp delivery_detail(:mongo, _),
    do: "getMore entregou a mudança. O token segue na memória do handler até o checkpoint."

  defp empty(state),
    do:
      State.note(
        state,
        :idle,
        "Nenhuma entrega",
        "O consumidor não encontrou uma mensagem disponível."
      )

  # saved denotes the next Kafka offset; our application IDs start at 1.
  # Resetting a running consumer's position does not commit it to Kafka.
  defp reset_offset_if_needed(%{profile: :kafka} = state) do
    floor = kafka_floor(state)

    if state.position < floor do
      State.note(
        %{state | position: floor},
        :reset,
        "Offset fora da retenção",
        "auto.offset.reset=earliest posicionou a leitura no offset #{floor}. O commit do grupo permanece #{state.saved}."
      )
    else
      state
    end
  end

  defp reset_offset_if_needed(state), do: state

  defp kafka_floor(state) do
    state.entries
    |> Map.values()
    |> Enum.filter(& &1.stored)
    |> Enum.map(&(&1.id - 1))
    |> Enum.min(fn -> state.sequence end)
  end

  @spec checkpoint(State.t(), State.entry()) :: {:ok | :stale, State.t()}
  def checkpoint(%{profile: :sqs} = state, entry)
      when entry.visible_at <= state.clock or not entry.stored do
    {:stale,
     State.note(
       state,
       :warning,
       "Recibo obsoleto · #{State.label(entry.id)}",
       "Neste percurso a exclusão falhou após o prazo. A cópia local será liberada.",
       entry.id
     )}
  end

  def checkpoint(%{profile: profile} = state, entry) when profile in [:sqs, :rabbitmq] do
    operation = if profile == :sqs, do: "DeleteMessage", else: "basic.ack"
    next = State.update_entry(state, entry.id, &%{&1 | stored: false})

    {:ok,
     State.note(
       next,
       :ack,
       "#{operation} · #{State.label(entry.id)}",
       "O serviço removeu a mensagem da fila.",
       entry.id
     )}
  end

  def checkpoint(%{profile: :kafka} = state, entry) do
    state = %{state | saved: entry.id}

    {:ok,
     State.note(
       state,
       :ack,
       "Commit · offset #{entry.id}",
       "O grupo retomará na próxima posição. O registro permanece no log enquanto retido.",
       entry.id
     )}
  end

  def checkpoint(%{profile: :mongo} = state, entry) do
    state = %{state | saved: entry.id, token_at: entry.born, token_kind: :event}

    {:ok,
     State.note(
       state,
       :ack,
       "Token salvo · #{State.label(entry.id)}",
       "A aplicação guardou o resume token após esta mudança. O servidor não recebeu um ACK de fila.",
       entry.id
     )}
  end

  @doc """
  Política do consumidor ao tratar um erro recuperável anterior ao efeito.
  Kafka escolhe seek e MongoDB reabre o cursor usando o checkpoint da aplicação.
  Redis abandona a cópia do handler; o restante de seu buffer permanece íntegro.
  """
  @spec failed_delivery(State.t(), pos_integer()) :: State.t()
  def failed_delivery(state, id) do
    state = State.update_entry(state, id, &%{&1 | failures: &1.failures + 1})

    if state.profile == :rabbitmq and state.dlq_enabled and
         State.fetch(state, id).failures >= @rabbit_max_failures do
      state
      |> State.note(
        :failed,
        "Erro no handler · #{State.label(id)}",
        "Segunda falha. O worker executou basic.reject com requeue=false.",
        id
      )
      |> DeadLetter.isolate(id)
    else
      state
      |> State.note(
        :failed,
        "Erro no handler · #{State.label(id)}",
        retry_detail(state.profile),
        id
      )
      |> retry(id)
    end
  end

  defp retry(state, id) do
    case state.profile do
      :kafka -> %{state | position: id - 1}
      :mongo -> reconnect(state)
      _ -> state
    end
  end

  defp retry_detail(:rabbitmq),
    do: "O handler enviou basic.nack com requeue=true; a fila pode reenviar a mensagem."

  defp retry_detail(:sqs),
    do: "O handler abandonou o recibo sem DeleteMessage; a fila segue o prazo de visibilidade."

  defp retry_detail(:kafka),
    do:
      "A aplicação executou seek para reler este offset na partição 0; o commit permanece salvo."

  defp retry_detail(:mongo),
    do: "A aplicação fechou o cursor e tentou um novo watch com o último resume token salvo."

  defp retry_detail(:redis),
    do: "O handler descartou a cópia local. A assinatura continua ativa para outros eventos."

  @spec reconnect(State.t()) :: State.t()
  def reconnect(%{profile: :mongo} = state) do
    if Retention.token_valid?(state) do
      %{state | blocked: false, read_at: state.token_at}
      |> State.note(
        :resume,
        "Stream retomado",
        "resumeAfter abriu o cursor a partir do token salvo."
      )
    else
      history_lost(state)
    end
  end

  def reconnect(%{profile: :kafka} = state),
    do: reset_offset_if_needed(%{state | position: state.saved})

  def reconnect(state), do: state

  defp history_lost(state) do
    %{state | blocked: true}
    |> State.note(
      :warning,
      "Histórico de retomada perdido",
      "O oplog já girou. Para acompanhar novas mudanças, abra um novo stream a partir de agora."
    )
  end

  @spec reopen(State.t()) :: State.t()
  def reopen(%{profile: :mongo, online: true, blocked: true} = state) do
    %{
      state
      | blocked: false,
        saved: state.sequence,
        read_at: state.clock,
        token_at: state.clock,
        token_kind: :anchor
    }
    |> State.note(
      :reopen,
      "Novo stream aberto",
      "Novo ponto inicial no presente. Mudanças da lacuna precisam de reconciliação externa."
    )
  end

  def reopen(state),
    do:
      State.note(
        state,
        :info,
        "Reabertura indisponível",
        "Use esta ação num stream MongoDB conectado com retomada bloqueada."
      )
end
