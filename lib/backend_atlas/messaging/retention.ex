defmodule BackendAtlas.Messaging.Retention do
  @moduledoc """
  Comprime a janela de recuperação em oito unidades virtuais. Para Kafka a
  limpeza de segmentos elegíveis ocorre na fronteira simulada; para MongoDB,
  escritas de fundo fazem o oplog girar mesmo com a coleção observada ociosa.
  Os tempos são parâmetros de uma experiência, não valores dos provedores.
  """
  alias BackendAtlas.Messaging.State

  @window 8
  @visibility 2
  @dlq_window 16
  @spec window() :: pos_integer()
  def window, do: @window
  @spec visibility() :: pos_integer()
  def visibility, do: @visibility

  @spec token_valid?(State.t()) :: boolean()
  def token_valid?(state), do: state.clock - state.token_at < @window

  @spec advance(State.t(), pos_integer()) :: State.t()
  def advance(state, units) do
    state = %{state | clock: state.clock + units}
    detail = explanation(state.profile, units)
    state = State.note(state, :clock, "Relógio +#{units}", detail)
    if state.profile in [:sqs, :kafka, :mongo], do: sweep(state, units), else: state
  end

  defp explanation(:rabbitmq, _), do: "Fila sem TTL. A passagem do tempo preserva as mensagens."
  defp explanation(:redis, _), do: "O canal não mantém histórico para replay."
  defp explanation(:mongo, 8), do: "Escritas de fundo avançam a janela do oplog em 8 unidades."
  defp explanation(:kafka, 8), do: "Segmentos elegíveis à política delete passam por uma limpeza."

  defp explanation(:sqs, 8),
    do: "A fila alcança a janela de retenção de 8 unidades do laboratório."

  defp explanation(_, _), do: "Uma unidade do relógio virtual do laboratório."

  defp sweep(state, units) do
    state.entries
    |> Map.values()
    |> Enum.sort_by(& &1.id)
    |> Enum.reduce(state, &sweep_entry(&1, &2, units))
  end

  defp sweep_entry(%{dlq_order: order} = entry, %{profile: :sqs} = state, _units)
       when not is_nil(order) and state.clock - entry.born >= @dlq_window do
    state
    |> State.update_entry(entry.id, &%{&1 | dlq_order: nil})
    |> State.note(
      :expired,
      "Expirou na DLQ · #{State.label(entry.id)}",
      "A DLQ Standard alcançou 16 unidades desde a entrada original na fila de origem.",
      entry.id
    )
  end

  defp sweep_entry(%{stored: false}, state, _units), do: state

  defp sweep_entry(entry, state, _units) when state.clock - entry.born >= @window do
    state
    |> State.update_entry(entry.id, &%{&1 | stored: false})
    |> State.note(
      :expired,
      "Retenção encerrada · #{State.label(entry.id)}",
      "A cópia saiu do armazenamento do serviço.",
      entry.id
    )
  end

  defp sweep_entry(entry, %{profile: :sqs} = state, units)
       when entry.visible_at > state.clock - units and entry.visible_at <= state.clock do
    State.note(
      state,
      :visible,
      "Visível novamente · #{State.label(entry.id)}",
      "O prazo do recibo anterior terminou.",
      entry.id
    )
  end

  defp sweep_entry(_entry, state, _units), do: state
end
