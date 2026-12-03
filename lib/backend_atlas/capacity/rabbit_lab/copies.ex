defmodule BackendAtlas.Capacity.RabbitLab.Copies do
  @moduledoc """
  Coortes compactas da fila e do buffer local. Uma cópia que retorna ao
  broker leva consigo a informação de efeito anterior. A preferência por
  reentregas é a ordem determinística deste ensaio.
  """

  defstruct fresh: 0, retry: 0, effected: 0

  @type t :: %__MODULE__{
          fresh: non_neg_integer(),
          retry: non_neg_integer(),
          effected: non_neg_integer()
        }

  def count(%__MODULE__{} = c), do: c.fresh + c.retry + c.effected

  def merge(a, b) do
    %__MODULE__{
      fresh: a.fresh + b.fresh,
      retry: a.retry + b.retry,
      effected: a.effected + b.effected
    }
  end

  def returned(inbox, pending_ack),
    do: %__MODULE__{retry: inbox.fresh + inbox.retry, effected: inbox.effected + pending_ack}

  def take(c, limit) do
    done = min(limit, c.effected)
    retried = min(limit - done, c.retry)
    fresh = min(limit - done - retried, c.fresh)

    {%__MODULE__{effected: done, retry: retried, fresh: fresh},
     %__MODULE__{effected: c.effected - done, retry: c.retry - retried, fresh: c.fresh - fresh}}
  end
end
