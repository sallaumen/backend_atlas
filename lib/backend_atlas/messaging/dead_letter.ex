defmodule BackendAtlas.Messaging.DeadLetter do
  @moduledoc """
  Desvio para a fila de falhas e reenvio administrativo. A mesma chave de
  negócio pode atravessar envelopes distintos. O modelo realiza as operações
  de infraestrutura bem-sucedidas em uma transição de tempo virtual.
  """
  alias BackendAtlas.Messaging.State

  @spec configure(State.t(), boolean()) :: State.t()
  def configure(%{profile: profile} = state, enabled) when profile in [:sqs, :rabbitmq] do
    detail = policy(profile, enabled)
    title = if enabled, do: "Desvio para DLQ ativo", else: "Desvio para DLQ desativado"
    State.note(%{state | dlq_enabled: enabled}, :policy, title, detail)
  end

  def configure(state, _enabled), do: unavailable(state)

  defp policy(:sqs, true),
    do: "Fila Standard com maxReceiveCount=2. A política conta recepções do envelope."

  defp policy(:rabbitmq, true),
    do:
      "Fila clássica com DLX. O worker rejeita a entrega após duas falhas registradas por envelope."

  defp policy(_, false),
    do:
      "Novas falhas seguem a política normal do consumidor. As cópias isoladas continuam na fila de falhas."

  @spec isolate(State.t(), pos_integer()) :: State.t()
  def isolate(state, id) do
    order = state.dlq_sequence + 1

    %{state | dlq_sequence: order}
    |> State.update_entry(id, &%{&1 | dlq_order: order, stored: false})
    |> State.note(
      :dead_letter,
      "Na fila de falhas · #{State.label(id)}",
      reason(state.profile),
      id
    )
  end

  defp reason(:sqs),
    do:
      "A fila já entregou o envelope duas vezes. Ao tentar outra leitura após a visibilidade, o SQS o moveu para a DLQ."

  defp reason(:rabbitmq),
    do: "O DLX recebeu a publicação rejeitada e o binding a encaminhou para a fila de falhas."

  @spec redrive(State.t()) :: State.t()
  def redrive(%{profile: profile} = state) when profile in [:sqs, :rabbitmq] do
    state.entries
    |> Map.values()
    |> Enum.reject(&is_nil(&1.dlq_order))
    |> Enum.sort_by(& &1.dlq_order)
    |> redrive_batch(state)
  end

  def redrive(state), do: unavailable(state)

  defp redrive_batch([], state),
    do:
      State.note(state, :idle, "Fila de falhas vazia", "Não há mensagens isoladas para reenviar.")

  defp redrive_batch(_entries, %{profile: :rabbitmq, bound: false} = state),
    do:
      State.note(
        state,
        :warning,
        "Origem sem binding",
        "O operador exige roteamento confirmado antes de dar ACK na fila de falhas. As cópias permanecem isoladas."
      )

  defp redrive_batch(entries, state), do: Enum.reduce(entries, state, &redrive_entry/2)

  defp redrive_entry(entry, state) do
    next = %{
      entry
      | dlq_order: nil,
        stored: true,
        visible_at: state.clock,
        born: state.clock,
        receives: 0,
        failures: 0,
        envelope_version: entry.envelope_version + 1
    }

    state
    |> State.enqueue(next)
    |> State.note(
      :redrive,
      "De volta à origem · #{State.label(entry.id)}",
      redrive_detail(state.profile, next),
      entry.id
    )
  end

  defp redrive_detail(:sqs, entry),
    do:
      "Redrive direto à fila SQS. Novo MessageId didático #{envelope_id(entry)}. O enfileiramento reiniciou e a chave de negócio foi preservada."

  defp redrive_detail(:rabbitmq, _entry),
    do:
      "O operador republicou no exchange original, verificou o roteamento e o publisher confirm, e confirmou a cópia da DLQ. O corpo conserva a chave de negócio."

  defp unavailable(state),
    do:
      State.note(
        state,
        :info,
        "Perfil sem DLQ configurável",
        "Isolar falhas neste consumidor exige uma estratégia adicional da aplicação."
      )

  @spec envelope_id(State.entry()) :: String.t()
  def envelope_id(entry), do: "sqs-#{State.label(entry.id)}.#{entry.envelope_version}"
end
