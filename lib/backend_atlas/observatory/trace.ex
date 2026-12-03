defmodule BackendAtlas.Observatory.Trace do
  @moduledoc """
  Recorte de um único ID desde sua admissão. Preserva o primeiro evento e as
  últimas transições, mesmo se outras publicações esgotarem a janela do serviço.
  """
  @tail 15
  defstruct [
    :id,
    :first,
    recent: [],
    count: 0,
    phase_counts: %{},
    next: false,
    poisoned_at_entry: false
  ]

  def admit(%{id: nil}, id, poison), do: start(id, poison)
  def admit(%{next: true}, id, poison), do: start(id, poison)
  def admit(_trace, id, true), do: start(id, true)
  def admit(trace, _id, false), do: trace

  defp start(id, poison), do: %__MODULE__{id: id, poisoned_at_entry: poison}

  def record(%{id: id} = trace, id, event) when is_integer(id) do
    counts = Map.update(phase_counts(trace), event.phase, 1, &(&1 + 1))

    trace
    |> store(event)
    |> Map.put(:phase_counts, counts)
  end

  def record(trace, _id, _event), do: trace

  defp store(%{first: nil} = trace, event), do: %{trace | first: event, count: 1}

  defp store(trace, event),
    do: %{trace | count: trace.count + 1, recent: Enum.take([event | trace.recent], @tail)}

  def phase_counts(%{phase_counts: counts}), do: counts

  # Salas já abertas só conseguem reconstituir contagens dos detalhes que ainda guardam.
  def phase_counts(trace), do: Enum.frequencies_by(events(trace), & &1.phase)

  def events(%{first: nil}), do: []
  def events(trace), do: [trace.first | Enum.reverse(trace.recent)]
end
