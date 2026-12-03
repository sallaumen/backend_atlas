defmodule BackendAtlas.Capacity.SqsFifoTest do
  use ExUnit.Case, async: true
  import Phoenix.LiveViewTest, only: [render_component: 2]
  alias BackendAtlas.Capacity.{SqsFifo, SqsLab}

  defp room(second, ids, opts \\ []) do
    Map.merge(
      %{
        second: second,
        window_ids: Enum.map(ids, &%{id: &1}),
        workers: 2,
        consumer_rate: 2,
        online: true
      },
      Map.new(opts)
    )
  end

  test "uma chave ocupa um leitor e duas podem ocupar dois, sempre com batch 1" do
    lab = SqsFifo.new(room(0, [])) |> SqsFifo.advance(room(1, 1..10, workers: 4))
    assert lab.offered == 10
    assert SqsFifo.ceiling(:one, room(1, [], workers: 4)) == 2
    assert SqsFifo.ceiling(:two, room(1, [], workers: 4)) == 4
    assert SqsFifo.ceiling(:two, room(1, [], workers: 1)) == 2
    assert SqsFifo.rate(lab.cases.one) == 2
    assert SqsFifo.rate(lab.cases.two) == 4
    assert {lab.cases.one.parallel, lab.cases.two.parallel} == {1, 2}

    assert {SqsFifo.head(lab.cases.one.groups.a), SqsFifo.head(lab.cases.two.groups.a),
            SqsFifo.head(lab.cases.two.groups.b)} == {3, 5, 6}

    assert SqsFifo.advance(lab, room(1, 1..10, workers: 1)) == lab
    assert lab.window_workers == 4
    assert SqsFifo.advance(lab, room(2, [], workers: 1)).window_workers == 1

    assert Enum.all?(lab.cases, fn {_, scenario} ->
             lab.offered ==
               SqsFifo.done(scenario) +
                 Enum.sum_by(scenario.groups, fn {_, g} -> SqsFifo.pending(g) end)
           end)
  end

  test "cortar A só reentrega sua cabeça depois do prazo, enquanto B continua" do
    lab = SqsFifo.new(room(0, [])) |> SqsFifo.command({:arm, true})
    cut = SqsFifo.advance(lab, room(1, 1..18))
    assert %{id: 1, at: 1, until: 4, recovered: nil} = cut.cases.two.cut
    assert SqsFifo.head(cut.cases.two.groups.a) == 1
    assert cut.cases.two.groups.a.attempts == 1
    assert cut.cases.two.groups.b.deleted == 2

    wait = cut |> SqsFifo.advance(room(2, [])) |> SqsFifo.advance(room(3, []))
    assert {wait.cases.two.groups.a.deleted, wait.cases.two.groups.b.deleted} == {0, 6}
    assert SqsFifo.head(wait.cases.two.groups.a) == 1

    back = SqsFifo.advance(wait, room(4, []))
    assert %{id: 1, recovered: 4} = back.cases.two.cut
    assert %{deleted: 2, attempts: 3, redeliveries: 1, lease: nil} = back.cases.two.groups.a
    assert SqsFifo.head(back.cases.two.groups.a) == 5
    assert back.cases.two.groups.b.deleted == 8
    assert %{id: 1, recovered: 4} = back.cases.one.cut
  end

  test "um segundo corte pode produzir reentrega antes de qualquer exclusão no grupo" do
    lab =
      SqsFifo.new(room(0, []))
      |> SqsFifo.command({:arm, true})
      |> SqsFifo.advance(room(1, 1..10))
      |> SqsFifo.command({:arm, true})

    lost_again = Enum.reduce(2..4, lab, fn t, m -> SqsFifo.advance(m, room(t, [])) end)
    assert %{attempts: 2, redeliveries: 1, deleted: 0, last: nil} = lost_again.cases.two.groups.a
    assert %{phase: :cut, id: 1, at: 4} = SqsFifo.cut_report(lost_again, :two, 10)
    assert SqsFifo.head(lost_again.cases.two.groups.a) == 1
  end

  test "um mesmo pedido de corte pode atingir M003 ou M005 conforme o progresso da cabeça" do
    lab =
      SqsFifo.new(room(0, [])) |> SqsFifo.advance(room(1, 1..10)) |> SqsFifo.command({:arm, true})

    assert %{phase: :armed, id: 3} = SqsFifo.cut_report(lab, :one, 10)
    assert %{phase: :armed, id: 5} = SqsFifo.cut_report(lab, :two, 10)

    lost = SqsFifo.advance(lab, room(2, 11..20))
    assert %{phase: :cut, id: 3, at: 2} = SqsFifo.cut_report(lost, :one, 20)
    assert %{phase: :cut, id: 5, at: 2} = SqsFifo.cut_report(lost, :two, 20)

    back = Enum.reduce(3..5, lost, fn t, m -> SqsFifo.advance(m, room(t, [])) end)
    assert %{phase: :recovered, id: 3, recovered: 5} = SqsFifo.cut_report(back, :one, 20)
    assert %{phase: :recovered, id: 5, recovered: 5} = SqsFifo.cut_report(back, :two, 20)
  end

  test "IDs ainda por publicar são previstos, e cancelar preserva o corte já ocorrido em uma das configurações" do
    first = SqsFifo.new(room(5, [])) |> SqsFifo.command({:arm, true})
    assert %{phase: :future, id: 22} = SqsFifo.cut_report(first, :one, 21)
    assert %{phase: :future, id: 23} = SqsFifo.cut_report(first, :two, 21)
    only_even = SqsFifo.advance(first, room(6, [22]))
    cancelled = SqsFifo.command(only_even, {:arm, false})
    assert %{phase: :cut, id: 22} = SqsFifo.cut_report(cancelled, :one, 22)
    assert %{phase: :cancelled, id: nil} = SqsFifo.cut_report(cancelled, :two, 22)

    rearmed = cancelled |> SqsFifo.command({:arm, true}) |> SqsFifo.command({:arm, false})
    assert %{phase: :cancelled, id: nil} = SqsFifo.cut_report(rearmed, :one, 22)
  end

  test "um leitor alterna as chaves e uma fila sem leitores conserva os IDs" do
    lab =
      SqsFifo.new(room(50, []))
      |> SqsFifo.advance(room(51, 100..105, workers: 1, consumer_rate: 1))
      |> SqsFifo.advance(room(52, [], workers: 1, consumer_rate: 1))

    assert lab.cases.two.groups.a.last.id == 101
    assert lab.cases.two.groups.b.last.id == 100
    assert lab.cases.two.parallel == 1
    offline = SqsFifo.advance(lab, room(53, 106..108, online: false))
    zero = SqsFifo.advance(offline, room(54, [], consumer_rate: 0))
    assert SqsFifo.done(zero.cases.two) == 2
    assert SqsFifo.head(zero.cases.two.groups.b) == 102
  end

  test "o oráculo de listas conserva o ID exato nas mudanças de inspeção, leitores e ritmos" do
    initial = {SqsFifo.new(room(0, [])), %{one: %{a: [], b: []}, two: %{a: [], b: []}}, 36}

    Enum.reduce(1..120, initial, fn t, {prev, queues, previous_id} ->
      n = rem(t * 17, 15)
      ids = Enum.to_list((previous_id + 1)..(previous_id + n)//1)
      cfg = room(t, ids, workers: rem(t, 4) + 1, consumer_rate: rem(t, 7), online: rem(t, 6) != 0)
      lab = prev |> SqsFifo.command({:select, if(rem(t, 3) == 1, do: :two, else: :one)})
      lab = if rem(t, 13) == 4, do: SqsFifo.command(lab, {:arm, true}), else: lab
      next = SqsFifo.advance(lab, cfg)

      queues =
        Map.new(next.cases, fn {mode, scenario} ->
          groups =
            Map.new(scenario.groups, fn {name, group} ->
              adds = Enum.filter(ids, &(route(mode, &1) == name))
              expected = queues[mode][name] ++ adds
              {served, left} = Enum.split(expected, group.window)
              if served != [], do: assert(group.last.id == List.last(served))
              assert SqsFifo.head(group) == List.first(left)
              assert SqsFifo.pending(group) == length(left)
              {name, left}
            end)

          assert SqsFifo.done(scenario) + length(groups.a) + length(groups.b) == next.offered
          {mode, groups}
        end)

      {next, queues, previous_id + n}
    end)
  end

  test "um checkpoint Standard antigo ganha uma bancada FIFO a partir da próxima publicação" do
    old = SqsLab.new(room(30, [])) |> Map.delete(:fifo)
    prepared = SqsLab.command(old, {:fifo, {:select, :one}})
    assert prepared.fifo.started == 30
    next = SqsLab.advance(prepared, room(31, 300..309))
    assert next.fifo.selected == :one
    assert next.fifo.offered == 10
    assert SqsFifo.head(next.fifo.cases.one.groups.a) == 302
  end

  test "um snapshot que conhece o pico mas não o total histórico de leitores mostra só o pico" do
    model = SqsFifo.new(room(0, [])) |> SqsFifo.advance(room(1, 1..10))
    old = Map.delete(model, :window_workers)
    current = Map.put(room(1, 1..10, workers: 1), :published, 10)

    html =
      render_component(&BackendAtlasWeb.SqsFifoPanel.panel/1,
        lab: old,
        room: current,
        target: "#live-sqs"
      )

    assert html =~ ~s(id="sqs-fifo-parallel">2</b>)
    refute html =~ "de 1</span> leitores em paralelo"
    refute html =~ "Aguardando a primeira janela de consumo"
  end

  defp route(:two, id) when rem(id, 2) == 0, do: :b
  defp route(_, _), do: :a
end
