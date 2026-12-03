defmodule BackendAtlas.Capacity.KafkaFetch do
  @moduledoc """
  Créditos de leitura compartilhados pelo mesmo grupo de quota em cada broker.
  Um registro custa uma unidade. O calendário reserva a parcela das partições
  e o polling distribui créditos que elas deixaram livres. Só a leitura no líder
  usa esses créditos.
  """
  alias BackendAtlas.Capacity.KafkaFetchPlan
  alias BackendAtlas.Observatory.KafkaRouting

  # O entry point anterior também funciona enquanto as salas carregam os novos módulos.
  def allocate(logs, layout, last_read, window, rate, limit) do
    {updated, cursors, _plan} = allocate(logs, layout, last_read, window, rate, limit, nil)
    {updated, cursors}
  end

  def allocate(logs, layout, last_read, window, rate, limit, previous) do
    readers = 1..min(layout.workers, layout.partitions)
    order = readers |> Enum.to_list() |> rotate(window)
    polls = Map.new(readers, fn r -> {r, KafkaRouting.assigned(r, layout)} end)

    edges =
      for {p, log} <- Enum.sort(logs),
          broker = log.replica_set.leader,
          do: {p, rem(p, layout.workers) + 1, broker}

    brokers = Map.new(edges, fn {_, _, broker} -> {broker, limit} end)
    {reserved, plan} = KafkaFetchPlan.for_window(previous, edges, rate, limit, window)

    state = %{
      logs: logs,
      cursors: last_read,
      brokers: brokers,
      readers: Map.new(readers, &{&1, rate})
    }

    state = Enum.reduce(reserved, state, &reserve/2) |> turns(polls, order, rate)
    {state.logs, state.cursors, plan}
  end

  defp reserve({partition, reader, budget}, state) do
    case min(budget, state.logs[partition].backlog) do
      0 -> state
      n -> take(state, reader, partition, n)
    end
  end

  defp rotate(order, offset) do
    {earlier, later} = Enum.split(order, rem(offset, length(order)))
    later ++ earlier
  end

  defp turns(state, _polls, _order, 0), do: state

  defp turns(state, polls, order, remaining) do
    {state, progress} =
      Enum.reduce(order, {state, false}, fn reader, {running, progress} ->
        assigned = KafkaRouting.poll_order(polls[reader], Map.get(running.cursors, reader, -1))

        case running.readers[reader] > 0 && Enum.find(assigned, &readable?(running, &1)) do
          part when is_integer(part) -> {take(running, reader, part, 1), true}
          _ -> {running, progress}
        end
      end)

    if progress, do: turns(state, polls, order, remaining - 1), else: state
  end

  defp readable?(state, p) do
    log = state.logs[p]

    log.backlog > 0 and log.replica_set.leader != nil and
      state.brokers[log.replica_set.leader] > 0
  end

  defp take(state, reader, p, n) do
    log = state.logs[p]
    broker = log.replica_set.leader
    next = %{log | backlog: log.backlog - n, offset: log.offset + n, consumed: log.consumed + n}

    %{
      state
      | logs: Map.put(state.logs, p, next),
        cursors: Map.put(state.cursors, reader, p),
        brokers: Map.update!(state.brokers, broker, &(&1 - n)),
        readers: Map.update!(state.readers, reader, &(&1 - n))
    }
  end

  @doc "Máximo estrutural de registros/s para a atribuição atual e saldo suficiente."
  def ceiling(parts, rate, limit) do
    edges = parts |> Enum.filter(& &1.leader) |> Enum.group_by(& &1.worker, & &1.leader)
    if limit == 0, do: rate * map_size(edges), else: minimum_cut(edges, rate, limit)
  end

  # Corte mínimo da rede leitor → broker. Até quatro leitores, portanto no
  # máximo 16 subconjuntos, inclusive com leitores que compartilham um líder.
  defp minimum_cut(edges, rate, limit) do
    edges
    |> Map.keys()
    |> Enum.reduce([[]], fn reader, sets -> sets ++ Enum.map(sets, &[reader | &1]) end)
    |> Enum.map(fn subset ->
      brokers = subset |> Enum.flat_map(&Map.fetch!(edges, &1)) |> Enum.uniq()
      (map_size(edges) - length(subset)) * rate + length(brokers) * limit
    end)
    |> Enum.min()
  end

  @doc "Entrada constante que todos os líderes alcançados conseguem servir com esta distribuição."
  def sustainable(_parts, original, 0), do: original

  def sustainable(parts, original, limit) do
    per_broker = Enum.frequencies_by(parts, & &1.leader)
    busiest = per_broker |> Map.values() |> Enum.max(fn -> 1 end)
    min(original, Float.round(limit * length(parts) / busiest, 2))
  end
end
