defmodule BackendAtlas.Messaging.Worker do
  @moduledoc """
  Handler da aplicação, com política de idempotência e checkpoint em
  etapas independentes. Sair após confirmação antecipada descarta o trabalho
  local sem que o serviço volte a oferecê-lo.
  """
  alias BackendAtlas.Messaging.{State, Transport}

  @spec handle(State.t(), :receive | :effect | :ack | :fail) :: State.t()
  def handle(%{online: false} = state, _command),
    do:
      State.note(
        state,
        :offline,
        "Consumidor desconectado",
        "Reconecte o processo para executar esta ação."
      )

  def handle(%{handler: nil} = state, :receive), do: Transport.receive_next(state)

  def handle(%{handler: %{id: id}} = state, :receive),
    do:
      State.note(
        state,
        :idle,
        "Handler ocupado · #{State.label(id)}",
        "Conclua o efeito e o progresso desta entrega ou simule uma queda.",
        id
      )

  def handle(%{profile: :redis} = state, :ack) do
    State.note(
      state,
      :info,
      "Canal sem ACK",
      "Redis Pub/Sub não armazena progresso do assinante."
    )
  end

  def handle(%{handler: nil} = state, _command),
    do:
      State.note(
        state,
        :idle,
        "Handler sem mensagem",
        "Receba uma mensagem para executar esta ação."
      )

  def handle(%{handler: %{applied: true}} = state, :effect),
    do:
      State.note(
        state,
        :idle,
        "Efeito já executado nesta entrega",
        "Confirme o progresso ou simule a queda do consumidor."
      )

  def handle(%{handler: %{id: id, applied: false, confirmed: false}} = state, :fail),
    do: Transport.failed_delivery(%{state | handler: nil}, id)

  def handle(state, :fail),
    do:
      State.note(
        state,
        :idle,
        "Etapa de falha já passou",
        "Injete o erro após receber e antes de confirmar o progresso ou aplicar o efeito."
      )

  def handle(state, :effect), do: apply_effect(state)

  def handle(%{handler: %{confirmed: true}} = state, :ack),
    do:
      State.note(
        state,
        :idle,
        "Progresso já confirmado",
        "A cópia em memória ainda pode produzir o efeito."
      )

  def handle(state, :ack), do: checkpoint(state)

  defp apply_effect(state) do
    work = state.handler
    entry = State.fetch(state, work.id)
    complete = work.confirmed or state.profile == :redis
    work = if complete, do: nil, else: %{work | applied: true}
    record_effect(%{state | handler: work}, entry)
  end

  # The destination records every event_id. When guarded, the key check
  # and the write are one pure transition, mirroring a single transaction.
  defp record_effect(%{idempotent: true} = state, %{effects: effects} = entry) when effects > 0 do
    %{state | suppressed: state.suppressed + 1}
    |> State.note(
      :suppressed,
      "Efeito suprimido · #{State.label(entry.id)}",
      "O destino já registrou este event_id. A nova entrega pode ser confirmada.",
      entry.id
    )
  end

  defp record_effect(state, entry) do
    {kind, title} =
      if entry.effects > 0,
        do: {:duplicate, "Efeito duplicado"},
        else: {:effect, "Efeito aplicado"}

    state
    |> State.update_entry(entry.id, &%{&1 | effects: &1.effects + 1})
    |> State.note(
      kind,
      "#{title} · #{State.label(entry.id)}",
      "Execução #{entry.effects + 1} do efeito externo para o mesmo ID.",
      entry.id
    )
  end

  defp checkpoint(state) do
    work = state.handler

    case Transport.checkpoint(state, State.fetch(state, work.id)) do
      {:ok, next} ->
        work = if work.applied, do: nil, else: %{work | confirmed: true}
        %{next | handler: work}

      {:stale, next} ->
        %{next | handler: nil}
    end
  end

  @spec disconnect(State.t()) :: State.t()
  def disconnect(%{online: false} = state),
    do: State.note(state, :idle, "Já desconectado", "O processo segue offline.")

  def disconnect(state) do
    detail = disconnect_detail(state.profile) <> interruption_detail(state.handler)

    %{state | online: false, handler: nil, inbox: :queue.new()}
    |> State.note(
      :disconnect,
      "Consumidor desconectado",
      detail,
      state.handler && state.handler.id
    )
    |> record_discarded_buffer(:queue.to_list(state.inbox))
  end

  defp record_discarded_buffer(state, ids) do
    Enum.reduce(ids, state, fn id, next ->
      State.note(
        next,
        :buffer_lost,
        "Buffer descartado · #{State.label(id)}",
        "O push já estava no buffer volátil. A desconexão descartou a cópia antes de o handler abri-la.",
        id
      )
    end)
  end

  defp interruption_detail(%{id: id, confirmed: true, applied: false}),
    do: " #{State.label(id)} tinha progresso confirmado; a queda abandonou o efeito pendente."

  defp interruption_detail(_), do: ""

  defp disconnect_detail(:sqs),
    do: "O processo perdeu a cópia local. A fila respeita o prazo de visibilidade de cada recibo."

  defp disconnect_detail(:rabbitmq),
    do: "O broker detectou o fechamento do canal e reenfileirou entregas sem basic.ack."

  defp disconnect_detail(:kafka),
    do: "O processo perdeu a posição local; o commit do grupo permanece disponível."

  defp disconnect_detail(:mongo),
    do: "O cursor do processo foi perdido. A aplicação conserva apenas o token salvo."

  defp disconnect_detail(:redis),
    do: "O assinante e seu buffer volátil saíram. Não há replay no canal."

  @spec connect(State.t()) :: State.t()
  def connect(%{online: true} = state),
    do: State.note(state, :idle, "Já conectado", "A conexão permanece aberta.")

  def connect(state) do
    %{state | online: true}
    |> State.note(
      :connect,
      "Consumidor conectado",
      "O processo abriu uma nova conexão com o serviço."
    )
    |> Transport.reconnect()
  end
end
