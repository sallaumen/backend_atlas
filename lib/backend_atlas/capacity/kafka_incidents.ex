defmodule BackendAtlas.Capacity.KafkaIncidents do
  @moduledoc """
  Registro limitado das alterações de disponibilidade observadas pelo controlador
  do ensaio. Várias transições podem acontecer no mesmo segundo virtual.
  """
  @limit 12

  def observe(journal, view, cause) do
    topology = %{
      policy: Map.take(view, [:brokers, :offline_brokers, :replication_factor, :min_isr]),
      partitions:
        Map.new(
          view.kafka_partitions,
          &{&1.id, Map.take(&1, [:leader, :isr, :replicas, :writable])}
        )
    }

    case journal do
      nil -> %{topology: topology, events: [], sequence: 0}
      %{topology: ^topology} -> journal
      _ -> record(journal, topology, view.second, cause)
    end
  end

  defp record(journal, topology, second, cause) do
    old = journal.topology.partitions
    new = topology.partitions
    changes = changes(old, new, cause)

    seq = journal.sequence + 1
    event = %{sequence: seq, second: second, cause: cause, changes: changes}
    %{topology: topology, events: Enum.take([event | journal.events], @limit), sequence: seq}
  end

  # O seletor alterna tópicos com históricos independentes. Uma P0 de um
  # tópico jamais pode representar o estado anterior da P0 do outro.
  defp changes(_old, new, {:partitions, _count}) do
    for {id, part} <- Enum.sort(new), do: %{id: id, before: nil, after: part}
  end

  defp changes(old, new, _cause) do
    ids = Enum.sort(Enum.uniq(Map.keys(old) ++ Map.keys(new)))
    for id <- ids, old[id] != new[id], do: %{id: id, before: old[id], after: new[id]}
  end
end
