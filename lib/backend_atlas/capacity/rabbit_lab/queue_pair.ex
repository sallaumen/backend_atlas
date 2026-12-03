defmodule BackendAtlas.Capacity.RabbitLab.QueuePair do
  @moduledoc """
  Duas filas duráveis declaradas separadamente em um cluster estável de três
  membros. Cada produtor oferece o mesmo ID em um canal dedicado à sua fila.
  O tipo e a composição são fixos; a indisponibilidade dos nós é reversível.

  As ofertas aguardam na aplicação quando a fila está indisponível. Na janela
  seguinte, a fila aceita publicações persistentes e o consumidor confirma o
  lote que efetivamente conclui. A eleição e a sincronização dispensam latência
  de rede neste recorte, e os discos permanecem íntegros durante as paradas.
  """
  @nodes [1, 2, 3]
  @empty %{confirms: 0, acks: 0}

  defstruct [
    :since,
    :source_start,
    :leader,
    nodes: MapSet.new(@nodes),
    offered: 0,
    classic: @empty,
    quorum: @empty,
    replica_commits: %{1 => 0, 2 => 0, 3 => 0}
  ]

  def new(second, published, nodes),
    do: %__MODULE__{since: second, source_start: published} |> set_nodes(nodes)

  def set_nodes(pair, nodes) do
    leader =
      cond do
        MapSet.size(nodes) < 2 -> nil
        MapSet.member?(nodes, pair.leader) -> pair.leader
        true -> Enum.min_by(nodes, &{-Map.fetch!(pair.replica_commits, &1), &1})
      end

    %{pair | nodes: nodes, leader: leader}
  end

  def advance(pair, incoming, budget) do
    offered = pair.offered + incoming

    classic = settle(pair.classic, MapSet.member?(pair.nodes, 1), offered, budget)
    quorum = settle(pair.quorum, !is_nil(pair.leader), offered, budget)

    copies =
      if pair.leader do
        Enum.reduce(pair.nodes, pair.replica_commits, &Map.put(&2, &1, quorum.confirms))
      else
        pair.replica_commits
      end

    %{pair | offered: offered, classic: classic, quorum: quorum, replica_commits: copies}
  end

  defp settle(queue, false, _offered, _budget), do: queue

  defp settle(queue, true, offered, budget),
    do: %{confirms: offered, acks: min(offered, queue.acks + budget)}

  def rows(pair), do: Enum.map([:classic, :quorum], &row(pair, &1))

  defp row(pair, type) do
    queue = Map.fetch!(pair, type)
    serving = if type == :classic, do: MapSet.member?(pair.nodes, 1), else: !is_nil(pair.leader)

    %{
      type: type,
      serving: serving,
      leader: if(type == :classic, do: 1, else: pair.leader),
      confirms: queue.confirms,
      acks: queue.acks,
      in_queue: queue.confirms - queue.acks,
      in_publisher: pair.offered - queue.confirms,
      copies: Enum.map(@nodes, &membership(pair, type, &1))
    }
  end

  defp membership(pair, type, id) do
    copy =
      cond do
        type == :quorum -> Map.fetch!(pair.replica_commits, id)
        id == 1 -> pair.classic.confirms
        true -> nil
      end

    %{
      id: id,
      member: !is_nil(copy),
      behind: if(is_integer(copy), do: Map.fetch!(pair, type).confirms - copy),
      online: MapSet.member?(pair.nodes, id),
      last: if(is_integer(copy) && copy > 0, do: pair.source_start + copy),
      role: role(type, id, pair.leader)
    }
  end

  defp role(:classic, 1, _), do: :host
  defp role(:classic, _, _), do: :none
  defp role(:quorum, id, id), do: :leader
  defp role(:quorum, _, _), do: :member
end
