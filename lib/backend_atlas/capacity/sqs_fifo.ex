defmodule BackendAtlas.Capacity.SqsFifo do
  @moduledoc """
  Duas filas FIFO contrafactuais recebem os mesmos IDs consecutivos da fonte.
  Na primeira todos pertencem a A. Na segunda A recebe os ímpares e B os
  pares. Cada grupo é uma progressão aritmética, com um cursor para o próximo
  ID. A memória por sala independe do atraso acumulado.

  Cada chamada recebe uma mensagem. Em uma vaga de trabalho o cliente recebe,
  conclui e exclui. O corte abandona uma única tentativa em A. A mensagem
  permanece na cabeça até voltar a ser recebida depois da visibilidade.
  """
  @visibility 3
  defstruct second: 0,
            started: 0,
            selected: :two,
            offered: 0,
            window_workers: nil,
            cut_sequence: 0,
            cases: %{}

  def new(room) do
    cases = %{one: scenario(1), two: scenario(2)}
    %__MODULE__{second: room.second, started: room.second, cases: cases}
  end

  def visibility, do: @visibility
  def ceiling(:one, room), do: min(room.workers, 1) * room.consumer_rate
  def ceiling(:two, room), do: min(room.workers, 2) * room.consumer_rate

  def command(lab, {:select, mode}) when mode in [:one, :two], do: %{lab | selected: mode}

  def command(lab, {:arm, true}) do
    sequence = Map.get(lab, :cut_sequence, 0) + 1

    cases =
      Map.new(lab.cases, fn {mode, state} ->
        {mode, Map.merge(state, %{armed: true, cut_sequence: sequence})}
      end)

    Map.merge(lab, %{cases: cases, cut_sequence: sequence})
  end

  def command(lab, {:arm, false}) do
    %{lab | cases: Map.new(lab.cases, fn {mode, state} -> {mode, %{state | armed: false}} end)}
  end

  def command(lab, _), do: lab

  def advance(%{second: now} = lab, %{second: now}), do: lab

  def advance(lab, room) do
    ids = room.window_ids

    cases =
      Map.new(lab.cases, fn {mode, state} ->
        {mode, state |> admit(mode, ids) |> consume(room)}
      end)

    %{lab | second: room.second, offered: lab.offered + length(ids), cases: cases}
    |> Map.put(:window_workers, room.workers)
  end

  def pending(group), do: group.admitted - group.deleted
  def head(%{admitted: n, deleted: n}), do: nil
  def head(group), do: group.first + group.stride * group.deleted
  def done(scenario), do: scenario.groups.a.deleted + scenario.groups.b.deleted
  def rate(scenario), do: scenario.groups.a.window + scenario.groups.b.window

  @doc "Estado do mesmo pedido de corte nos dois ensaios, inclusive enquanto só um o executou."
  def cut_report(lab, mode, published) do
    scene = lab.cases[mode]
    sequence = Map.get(lab, :cut_sequence, 0)
    cut = scene.cut

    cond do
      scene.armed ->
        case head(scene.groups.a) do
          nil -> %{phase: :future, id: next_a(mode, published)}
          id -> %{phase: :armed, id: id}
        end

      cut && Map.get(cut, :sequence, 0) == sequence ->
        Map.put(cut, :phase, if(cut.recovered, do: :recovered, else: :cut))

      sequence > 0 ->
        %{phase: :cancelled, id: nil}

      true ->
        %{phase: :none, id: nil}
    end
  end

  defp next_a(:one, published), do: published + 1
  defp next_a(:two, published), do: published + 1 + rem(published, 2)

  defp scenario(stride) do
    group = %{
      first: nil,
      stride: stride,
      admitted: 0,
      deleted: 0,
      window: 0,
      attempts: 0,
      redeliveries: 0,
      lease: nil,
      last: nil
    }

    %{groups: %{a: group, b: group}, next: :a, armed: false, cut: nil, parallel: 0}
  end

  defp admit(state, mode, ids) do
    groups =
      Map.new(state.groups, fn {key, group} ->
        {key, %{group | window: 0}}
      end)

    groups =
      Enum.reduce(ids, groups, fn %{id: id}, groups ->
        key = if mode == :two and rem(id, 2) == 0, do: :b, else: :a
        group = groups[key]
        Map.put(groups, key, %{group | admitted: group.admitted + 1, first: group.first || id})
      end)

    %{state | groups: groups, parallel: 0}
  end

  defp consume(state, %{online: false}), do: state
  defp consume(state, %{consumer_rate: 0}), do: state

  defp consume(state, room) do
    Enum.reduce_while(1..room.consumer_rate, state, fn _, state ->
      selected =
        [state.next, other(state.next)]
        |> Enum.filter(&ready?(state.groups[&1], room.second))
        |> Enum.take(room.workers)

      case selected do
        [] -> {:halt, state}
        groups -> {:cont, serve_round(state, groups, room.second)}
      end
    end)
  end

  defp ready?(group, now),
    do: pending(group) > 0 and (is_nil(group.lease) or group.lease.until <= now)

  defp serve_round(state, groups, now) do
    state =
      groups
      |> Enum.with_index(1)
      |> Enum.reduce(state, fn {key, reader}, acc ->
        serve(acc, key, reader, now)
      end)

    %{state | next: other(List.last(groups)), parallel: max(state.parallel, length(groups))}
  end

  defp serve(state, key, reader, now) do
    group = state.groups[key]
    id = head(group)
    retry = if group.lease, do: 1, else: 0
    group = %{group | attempts: group.attempts + 1, redeliveries: group.redeliveries + retry}

    if key == :a and state.armed do
      lease = %{until: now + @visibility}

      cut = %{
        id: id,
        at: now,
        until: lease.until,
        recovered: nil,
        sequence: Map.get(state, :cut_sequence, 0)
      }

      %{
        state
        | groups: Map.put(state.groups, key, %{group | lease: lease}),
          cut: cut,
          armed: false
      }
    else
      last = %{id: id, reader: reader, second: now}

      next = %{
        group
        | lease: nil,
          deleted: group.deleted + 1,
          window: group.window + 1,
          last: last
      }

      cut = if key == :a and retry == 1, do: %{state.cut | recovered: now}, else: state.cut
      %{state | groups: Map.put(state.groups, key, next), cut: cut}
    end
  end

  defp other(:a), do: :b
  defp other(:b), do: :a
end
