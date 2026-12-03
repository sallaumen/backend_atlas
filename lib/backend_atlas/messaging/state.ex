defmodule BackendAtlas.Messaging.State do
  @moduledoc """
  Dados da execução. O arquivo de observação conserva os IDs mesmo quando o
  transporte simulou exclusão. Apenas as entradas com `stored` pertencem ao
  armazenamento primário. Uma ordem de DLQ identifica uma cópia na fila de falhas. O handler e a caixa de entrada Redis são voláteis.
  """
  @type profile :: :sqs | :rabbitmq | :kafka | :mongo | :redis
  @type entry :: %{
          id: pos_integer(),
          enqueue_order: pos_integer(),
          payload: String.t(),
          born: non_neg_integer(),
          stored: boolean(),
          visible_at: non_neg_integer(),
          envelope_version: pos_integer(),
          receives: non_neg_integer(),
          failures: non_neg_integer(),
          dlq_order: pos_integer() | nil,
          deliveries: non_neg_integer(),
          effects: non_neg_integer()
        }
  @type handler :: %{id: pos_integer(), applied: boolean(), confirmed: boolean()}
  @type event :: %{
          time: non_neg_integer(),
          kind: atom(),
          message: String.t(),
          detail: String.t(),
          message_id: pos_integer() | nil
        }
  @type t :: %__MODULE__{
          profile: profile(),
          idempotent: boolean(),
          dlq_enabled: boolean(),
          dlq_sequence: non_neg_integer(),
          suppressed: non_neg_integer(),
          token_kind: :anchor | :event,
          online: boolean(),
          clock: non_neg_integer(),
          sequence: non_neg_integer(),
          enqueue_sequence: non_neg_integer(),
          entries: %{optional(pos_integer()) => entry()},
          handler: handler() | nil,
          inbox: :queue.queue(pos_integer()),
          saved: non_neg_integer(),
          position: non_neg_integer(),
          token_at: non_neg_integer(),
          read_at: non_neg_integer(),
          blocked: boolean(),
          bound: boolean(),
          events: [event()]
        }
  @enforce_keys [:profile, :inbox]
  defstruct profile: nil,
            idempotent: false,
            dlq_enabled: false,
            dlq_sequence: 0,
            suppressed: 0,
            token_kind: :anchor,
            online: true,
            clock: 0,
            sequence: 0,
            enqueue_sequence: 0,
            entries: %{},
            handler: nil,
            inbox: nil,
            saved: 0,
            position: 0,
            token_at: 0,
            read_at: 0,
            blocked: false,
            bound: true,
            events: []

  @spec append(t(), String.t()) :: t()
  def append(state, payload) do
    id = state.sequence + 1

    entry = %{
      id: id,
      payload: payload,
      born: state.clock,
      stored: true,
      visible_at: 0,
      envelope_version: 1,
      receives: 0,
      failures: 0,
      dlq_order: nil,
      deliveries: 0,
      effects: 0
    }

    state |> enqueue(entry) |> Map.put(:sequence, id)
  end

  @doc "Assign an envelope its position at the tail while preserving its business ID on redrive."
  def enqueue(state, entry) do
    sequence = Map.get(state, :enqueue_sequence, state.sequence) + 1
    entries = Map.put(state.entries, entry.id, Map.put(entry, :enqueue_order, sequence))
    state |> Map.put(:enqueue_sequence, sequence) |> Map.put(:entries, entries)
  end

  @spec update_entry(t(), pos_integer(), (entry() -> entry())) :: t()
  def update_entry(state, id, fun), do: %{state | entries: Map.update!(state.entries, id, fun)}

  @spec fetch(t(), pos_integer()) :: entry()
  def fetch(state, id), do: Map.fetch!(state.entries, id)

  @spec note(t(), atom(), String.t(), String.t()) :: t()
  @spec note(t(), atom(), String.t(), String.t(), pos_integer() | nil) :: t()
  def note(state, kind, message, detail, message_id \\ nil) do
    event = %{
      time: state.clock,
      kind: kind,
      message: message,
      detail: detail,
      message_id: message_id
    }

    %{state | events: [event | state.events]}
  end

  @spec label(pos_integer()) :: String.t()
  def label(id), do: "M" <> String.pad_leading(Integer.to_string(id), 3, "0")

  @spec start_work(t(), pos_integer()) :: t()
  def start_work(state, id), do: %{state | handler: %{id: id, applied: false, confirmed: false}}

  @spec record_delivery(t(), pos_integer(), String.t()) :: t()
  def record_delivery(state, id, detail) do
    {kind, verb} =
      if fetch(state, id).deliveries == 0,
        do: {:delivery, "Entregue"},
        else: {:redelivery, "Reentregue"}

    state
    |> update_entry(id, &%{&1 | deliveries: &1.deliveries + 1, receives: &1.receives + 1})
    |> note(kind, "#{verb} · #{label(id)}", detail, id)
  end
end
