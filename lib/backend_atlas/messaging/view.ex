defmodule BackendAtlas.Messaging.View do
  @moduledoc "Projeção das observações do experimento em indicadores de leitura."
  alias BackendAtlas.Messaging.{DeadLetter, State, Transport}

  @type message :: %{
          id: pos_integer(),
          label: String.t(),
          payload: String.t(),
          born: non_neg_integer(),
          stored: boolean(),
          local: :handler | :buffer | :none,
          eligible: boolean(),
          missed: boolean(),
          deliveries: non_neg_integer(),
          effects: non_neg_integer(),
          confirmed: boolean(),
          covered: boolean(),
          visible_in: non_neg_integer(),
          dead_letter: boolean(),
          failures: non_neg_integer(),
          envelope: String.t() | nil
        }
  @type t :: %{
          profile: State.profile(),
          messages: [message()],
          dlq_enabled: boolean(),
          dead_letters: non_neg_integer(),
          online: boolean(),
          clock: non_neg_integer(),
          published: non_neg_integer(),
          deliveries: non_neg_integer(),
          effects: non_neg_integer(),
          duplicates: non_neg_integer(),
          missed: non_neg_integer(),
          local: non_neg_integer(),
          pending: non_neg_integer(),
          inflight: non_neg_integer(),
          cursor: String.t(),
          events: [State.event()],
          redeliveries: non_neg_integer(),
          retained: non_neg_integer(),
          bound: boolean(),
          blocked: boolean(),
          idempotent: boolean(),
          suppressed: non_neg_integer()
        }
  @spec of(State.t()) :: t()
  def of(state) do
    entries = state.entries |> Map.values() |> Enum.sort_by(& &1.id)
    local = local_ids(state)

    confirmations =
      for %{kind: :ack, message_id: id} <- state.events, into: MapSet.new(), do: id

    messages = Enum.map(entries, &message(state, &1, local, confirmations))

    %{
      profile: state.profile,
      messages: messages,
      dlq_enabled: state.dlq_enabled,
      dead_letters: Enum.count(messages, & &1.dead_letter),
      online: state.online,
      clock: state.clock,
      published: state.sequence,
      deliveries: Enum.sum_by(entries, & &1.deliveries),
      effects: Enum.sum_by(entries, & &1.effects),
      duplicates: Enum.sum_by(entries, &max(0, &1.effects - 1)),
      redeliveries: Enum.sum_by(entries, &max(0, &1.deliveries - 1)),
      missed: Enum.count(messages, & &1.missed),
      local: MapSet.size(local),
      pending: available(state, entries),
      inflight: in_flight(state, entries),
      retained: Enum.count(entries, & &1.stored),
      cursor: cursor(state),
      bound: state.bound,
      blocked: state.blocked,
      idempotent: state.idempotent,
      suppressed: state.suppressed,
      events: Enum.reverse(state.events)
    }
  end

  @doc "Resultados comparáveis por ID após um comando, sem confundir retenção física com perda."
  def outcomes(state) do
    local = local_ids(state)

    Map.new(state.entries, fn {id, entry} ->
      {id,
       %{
         missed: if(missed?(state, entry, local), do: 1, else: 0),
         isolated: if(is_nil(entry.dlq_order), do: 0, else: 1),
         deliveries: entry.deliveries,
         effects: entry.effects
       }}
    end)
  end

  defp message(state, entry, local, confirmations) do
    %{
      id: entry.id,
      label: State.label(entry.id),
      payload: entry.payload,
      born: entry.born,
      stored: entry.stored,
      local: local_copy(state.handler, entry.id, local),
      eligible: Transport.eligible?(state, entry),
      missed: missed?(state, entry, local),
      deliveries: entry.deliveries,
      effects: entry.effects,
      confirmed: MapSet.member?(confirmations, entry.id),
      covered: state.profile in [:kafka, :mongo] and entry.id <= state.saved,
      visible_in: max(0, entry.visible_at - state.clock),
      dead_letter: not is_nil(entry.dlq_order),
      failures: entry.failures,
      envelope: envelope(state.profile, entry)
    }
  end

  defp envelope(:sqs, entry), do: DeadLetter.envelope_id(entry)

  defp envelope(_profile, _entry), do: nil

  defp local_copy(%{id: id}, id, _local), do: :handler
  defp local_copy(_, id, local), do: if(MapSet.member?(local, id), do: :buffer, else: :none)

  defp local_ids(state) do
    ids = MapSet.new(:queue.to_list(state.inbox))
    if state.handler, do: MapSet.put(ids, state.handler.id), else: ids
  end

  defp missed?(state, entry, local) do
    unreachable =
      not entry.stored or (state.profile in [:kafka, :mongo] and entry.id <= state.saved)

    entry.effects == 0 and unreachable and is_nil(entry.dlq_order) and
      not MapSet.member?(local, entry.id)
  end

  defp available(%{profile: :redis} = state, _entries), do: :queue.len(state.inbox)
  defp available(state, entries), do: Enum.count(entries, &Transport.eligible?(state, &1))

  defp in_flight(%{profile: :sqs} = state, entries) do
    Enum.count(entries, &(&1.stored and &1.visible_at > state.clock))
  end

  defp in_flight(%{profile: :rabbitmq, handler: %{confirmed: true}}, _entries), do: 0
  defp in_flight(%{handler: nil}, _entries), do: 0
  defp in_flight(_state, _entries), do: 1

  defp cursor(%{profile: :mongo, blocked: true}), do: "Token fora do oplog"
  defp cursor(%{profile: :mongo, token_kind: :anchor, token_at: 0}), do: "Token inicial"

  defp cursor(%{profile: :mongo, token_kind: :anchor, token_at: time}),
    do: "Token inicial · t=#{time}"

  defp cursor(%{profile: :mongo, saved: id}), do: "Token · #{State.label(id)}"
  defp cursor(%{profile: :kafka, saved: offset}), do: "Commit · #{offset}"
  defp cursor(%{profile: :rabbitmq, handler: %{confirmed: false}}), do: "Aguarda basic.ack"
  defp cursor(%{profile: :rabbitmq}), do: "ACK manual"

  defp cursor(%{profile: :sqs, handler: %{confirmed: false, id: id}} = state) do
    if State.fetch(state, id).visible_at <= state.clock,
      do: "Recibo vencido",
      else: "Recibo em uso"
  end

  defp cursor(%{profile: :sqs}), do: "DeleteMessage"
  defp cursor(%{profile: :redis}), do: "Sem checkpoint"
end
