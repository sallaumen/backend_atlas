defmodule BackendAtlas.Capacity.Measurement do
  @moduledoc "Medições de uma janela virtual completa e seus totais. A série curta guarda saldos em IDs."
  @window 24

  defstruct consumed: 0,
            copies: 0,
            lost: 0,
            lost_copies: 0,
            backlog: 0,
            pending_copies: 0,
            delta: 0,
            total_consumed: 0,
            total_copies: 0,
            total_lost: 0,
            total_lost_copies: 0,
            consumed_history: [0],
            history: [0]

  def record(last, backlog, consumed) do
    record(last, %{
      backlog: backlog,
      copies_pending: backlog,
      consumed: consumed,
      copies: consumed,
      lost: 0,
      lost_copies: 0
    })
  end

  def record(last, window) do
    %__MODULE__{
      consumed: window.consumed,
      copies: window.copies,
      lost: window.lost,
      lost_copies: window.lost_copies,
      backlog: window.backlog,
      pending_copies: window.copies_pending,
      delta: window.backlog - last.backlog,
      total_consumed: last.total_consumed + window.consumed,
      total_copies: last.total_copies + window.copies,
      total_lost: last.total_lost + window.lost,
      total_lost_copies: last.total_lost_copies + window.lost_copies,
      history: append(last.history, window.backlog),
      consumed_history: append(Map.get(last, :consumed_history, []), window.consumed)
    }
  end

  @doc "Mantém as últimas 24 observações, da mais antiga à mais recente."
  def append(history, observation), do: Enum.take(history ++ [observation], -@window)
end
