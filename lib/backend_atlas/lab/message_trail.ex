defmodule BackendAtlas.Lab.MessageTrail do
  @moduledoc """
  Projeta as observações de um ID em etapas de inspeção. A posição do comando
  preserva a ordem entre ações que acontecem no mesmo instante virtual.
  """
  alias BackendAtlas.Messaging.State

  @type stage :: %{
          position: pos_integer(),
          time: non_neg_integer(),
          kind: atom(),
          label: String.t(),
          events: [State.event()]
        }

  @spec for_message([State.event()], [pos_integer()], pos_integer()) :: [stage()]
  def for_message(events, positions, id) do
    events
    |> Enum.zip(positions)
    |> Enum.filter(fn {event, _} -> event.message_id == id end)
    |> Enum.chunk_by(fn {_, position} -> position end)
    |> Enum.map(&stage/1)
  end

  defp stage(group) do
    {last, position} = List.last(group)
    events = Enum.map(group, &elem(&1, 0))

    %{
      position: position,
      time: last.time,
      kind: last.kind,
      label: label(events, last),
      events: events
    }
  end

  defp label([%{kind: :publish}, %{kind: :delivery}], _), do: "Publicação e push"
  defp label([%{kind: :publish}, %{kind: :stored}], _), do: "Publicação e retenção"
  defp label(_, %{kind: :ack}), do: "Progresso confirmado"
  defp label(_, %{kind: :dead_letter}), do: "Isolamento na DLQ"
  defp label(_, %{kind: :redrive}), do: "Reenvio à origem"
  defp label(_, %{kind: :buffer_lost}), do: "Perda do buffer"

  defp label(_, event),
    do: String.replace_suffix(event.message, " · #{State.label(event.message_id)}", "")
end
