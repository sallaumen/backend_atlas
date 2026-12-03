defmodule BackendAtlas.Capacity.RabbitLab.DeadLetterPath do
  @moduledoc """
  Duas filas quorum hipotéticas rejeitam a mesma amostra com requeue=false.
  Uma usa o DLX padrão, a outra mantém as rejeitadas até o confirm do destino.
  Os contadores têm tamanho independente da quantidade de mensagens retidas.
  """
  defstruct destination: :available,
            arm_confirm: false,
            observed: 0,
            latest: nil,
            default_copies: 0,
            default_lost: 0,
            pending: 0,
            first_pending: nil,
            safe_copies: 0,
            confirmed: 0,
            duplicates: 0,
            uncertain: nil,
            last_repeat: nil,
            last_loss: nil

  def destination(state, status) when status in [:available, :unavailable, :unbound],
    do: %{state | destination: status}

  def arm(state), do: %{state | arm_confirm: true}

  def advance(state, _sample, false), do: state

  def advance(state, sample, true) do
    state
    |> reject_sample(sample)
    |> transfer()
  end

  defp reject_sample(state, nil), do: state

  defp reject_sample(state, id) do
    common = %{
      state
      | observed: state.observed + 1,
        latest: id,
        pending: state.pending + 1,
        first_pending: state.first_pending || id
    }

    if state.destination == :available do
      %{common | default_copies: common.default_copies + 1}
    else
      %{common | default_lost: common.default_lost + 1, last_loss: id}
    end
  end

  defp transfer(%{destination: :available, pending: n} = state) when n > 0 do
    held = if state.arm_confirm, do: 1, else: 0
    still_pending = if state.arm_confirm, do: state.first_pending
    repeat = if state.uncertain, do: 1, else: 0

    %{
      state
      | pending: held,
        first_pending: still_pending,
        uncertain: still_pending,
        confirmed: state.confirmed + n - held,
        safe_copies: state.safe_copies + n,
        duplicates: state.duplicates + repeat,
        last_repeat: state.uncertain || state.last_repeat,
        arm_confirm: false
    }
  end

  defp transfer(state), do: state
end
