defmodule BackendAtlas.Capacity.RabbitLabTest do
  use ExUnit.Case, async: true

  alias BackendAtlas.Capacity.RabbitLab, as: Lab

  defp room(opts \\ []),
    do:
      Enum.into(opts, %{
        run_id: 81,
        second: 0,
        published: 0,
        workers: 1,
        consumer_rate: 2,
        online: true
      })

  defp tick(s, n, opts \\ []),
    do: Lab.advance(s, room([second: s.second + 1, published: s.source_published + n] ++ opts))

  test "o crédito é por consumidor e inclui o efeito à espera de ACK" do
    s = Lab.new(room(workers: 2)) |> Lab.command({:prefetch, 2}) |> tick(10, workers: 2)
    assert %{ready: 6, unacked: 4, buffered: 0, after_effect: 4} = Lab.view(s)
    assert %{effects: 4, delivered: 4, manual_acks: 0} = s.totals

    next = tick(s, 10, workers: 2)
    assert %{ready: 12, unacked: 4} = Lab.view(next)
    assert %{effects: 8, manual_acks: 4} = next.totals
  end

  test "efeito seguido de queda repete o trabalho e a chave suprime a repetição" do
    base = Lab.new(room()) |> Lab.command(:hold) |> tick(4)
    assert %{after_effect: 2, buffered: 2} = Lab.view(base)
    down = Lab.command(base, {:connection, 1})
    assert %{ready: 4, unacked: 0} = Lab.view(down)

    up = Lab.command(down, {:connection, 1})
    repeated = tick(up, 0)
    assert %{redelivered: 4, duplicates: 2, effects: 4, manual_acks: 0} = repeated.totals
    guarded = up |> Lab.command(:idempotent) |> tick(0)
    assert %{redelivered: 4, suppressed: 2, duplicates: 0, effects: 2} = guarded.totals
  end

  test "auto-ack consome o ready sem basic.ack e a queda perde só o buffer deste leitor" do
    s = Lab.new(room()) |> Lab.command({:mode, :auto}) |> tick(10, workers: 2)
    assert %{ready: 0, buffered: 6, unacked: 0} = Lab.view(s)
    assert %{auto_settled: 10, manual_acks: 0, effects: 4} = s.totals
    s = Lab.command(s, {:connection, 1})
    assert %{lost: 3, lost_without_effect: 3} = s.totals
    assert %{buffered: 3, ready: 0} = Lab.view(s)
    assert tick(s, 0, workers: 2).totals.redelivered == 0
  end

  test "um nó isolado guarda ofertas no produtor até a maioria voltar" do
    s =
      Lab.new(room())
      |> tick(2)
      |> Lab.command({:replica, 1})
      |> Lab.command({:replica, 2})
      |> tick(7)

    assert %{admitted: 2, offered: 9, manual_acks: 0} = s.totals
    assert s.publisher_wait == 7
    s = s |> Lab.command({:replica, 1}) |> tick(0)
    assert %{admitted: 9, offered: 9, manual_acks: 2} = s.totals
    assert s.publisher_wait == 0
  end

  test "trocar política de ACK fecha os canais com a política anterior" do
    s = Lab.new(room()) |> tick(4) |> Lab.command({:mode, :auto})
    assert %{ready: 4, unacked: 0} = Lab.view(s)
    s = tick(s, 2) |> Lab.command({:mode, :manual})
    assert %{delivered: 10, effects: 4, duplicates: 2, redelivered: 4, lost: 4} = s.totals
    assert %{ready: 0, unacked: 0, buffered: 0} = Lab.view(s)
  end

  test "janelas idênticas não duplicam contadores e nova medição tem outra origem" do
    s = Lab.new(room(second: 20, published: 340)) |> tick(3)
    duplicate = Lab.advance(s, room(second: 21, published: 343))
    assert duplicate == s
    assert s.since == 20
    reset = Lab.advance(s, room(run_id: 82))
    assert reset.since == 0 and reset.totals.offered == 0
  end

  test "o mesmo ID atravessa canais, repete o efeito e finalmente recebe ACK" do
    s = Lab.new(room(second: 7, published: 32, workers: 2))
    s = s |> Lab.command(:hold) |> tick(6, workers: 2)
    assert %{id: 33, place: {:ack, 1}} = Lab.view(s).trace
    s = s |> Lab.command({:connection, 1}) |> Lab.command(:hold) |> tick(0, workers: 2)
    assert %{place: {:ack, 2}} = Lab.view(s).trace
    s = tick(s, 0, workers: 2)
    assert %{id: 33, place: :complete, events: events} = Lab.view(s).trace

    assert Enum.map(events, & &1.kind) ==
             [
               :offer,
               :confirm_publish,
               :deliver,
               :effect,
               :returned,
               :redeliver,
               :duplicate,
               :basic_ack
             ]

    assert List.last(events).reader == 2
  end

  test "rastrear a próxima oferta respeita o backlog anterior em cada coorte" do
    s = Lab.new(room()) |> Lab.command({:replica, 1}) |> Lab.command({:replica, 2}) |> tick(10)
    s = s |> Lab.command(:track) |> tick(3)
    assert %{id: 11, place: :publisher, rank: 11} = Lab.view(s).trace
    s = s |> Lab.command({:replica, 2}) |> tick(0)
    assert %{id: 11, place: :ready, rank: 7} = Lab.view(s).trace
    s = Enum.reduce(1..5, s, fn _, acc -> tick(acc, 0) end)
    assert %{id: 11, place: {:ack, 1}} = Lab.view(s).trace
    assert Lab.view(tick(s, 0)).trace.place == :complete
  end

  test "no-ack liquida na expedição e pode perder o ID antes do efeito" do
    s = Lab.new(room()) |> Lab.command({:mode, :auto}) |> tick(2, consumer_rate: 0)
    assert %{id: 1, place: {:buffer, 1}} = Lab.view(s).trace
    s = Lab.command(s, {:connection, 1})
    assert %{place: :lost, events: events} = Lab.view(s).trace

    assert Enum.map(events, & &1.kind) == [
             :offer,
             :confirm_publish,
             :deliver,
             :auto_settled,
             :lost
           ]
  end

  test "um confirm perdido gera outro envelope do mesmo ID, sem redelivery de consumidor" do
    state = Lab.new(room()) |> Lab.command(:lose_confirm) |> tick(1)
    assert %{publisher_acks: 0, publisher: %{phase: :uncertain, id: 1}} = Lab.view(state)
    assert %{effects: 1, admitted: 1, offered: 1} = state.totals

    state = tick(state, 0)
    assert %{publisher_acks: 1, publisher: %{phase: :retried, republished: 1}} = Lab.view(state)

    assert %{offered: 1, admitted: 2, delivered: 2, effects: 2, duplicates: 1, redelivered: 0} =
             state.totals

    assert List.last(state.publisher.copy.events).kind == :duplicate
    assert state.publisher.original.id == state.publisher.copy.id
    assert Lab.command(state, :lose_confirm).publisher.phase == :retried
    assert Lab.command(tick(state, 0), :lose_confirm).publisher.phase == :armed
  end

  test "chave atômica é comum aos dois consumidores mesmo com dois envelopes inéditos" do
    state = Lab.new(room(online: false)) |> Lab.command(:lose_confirm) |> Lab.command(:idempotent)
    state = state |> tick(1, online: false) |> tick(0, online: false)
    state = tick(state, 0, workers: 2)

    assert %{offered: 1, admitted: 2, delivered: 2, redelivered: 0, effects: 1, suppressed: 1} =
             state.totals

    assert %{kind: :effect, reader: 1} = List.last(state.publisher.original.events)
    assert %{kind: :suppressed, reader: 2} = List.last(state.publisher.copy.events)
  end

  test "republicação espera maioria e um descarte em no-ack reconhece o efeito do outro envelope" do
    state =
      Lab.new(room()) |> Lab.command({:mode, :auto}) |> Lab.command(:lose_confirm) |> tick(1)

    state = state |> Lab.command({:replica, 1}) |> Lab.command({:replica, 2}) |> tick(0)
    assert state.publisher.phase == :uncertain
    assert Lab.view(state).publisher_acks == 0
    state = state |> Lab.command({:replica, 2}) |> tick(0, consumer_rate: 0)
    state = Lab.command(state, {:connection, 1})
    assert state.totals.lost == 1 and state.totals.lost_without_effect == 0
    assert state.publisher.copy.place == :lost
  end

  test "alternância de leitores, maioria, crédito e falhas conserva as publicações" do
    Enum.reduce(1..490, Lab.new(room()), fn i, s ->
      cmd =
        Enum.at(
          [
            :hold,
            :idempotent,
            :lose_confirm,
            {:connection, 2},
            {:replica, 1},
            {:replica, 2},
            {:prefetch, 1},
            {:mode, :auto},
            {:prefetch, 8},
            {:mode, :manual}
          ],
          rem(i, 10)
        )

      s =
        Lab.command(s, cmd)
        |> tick(rem(i * 13, 81),
          workers: rem(i, 4) + 1,
          online: rem(i, 9) not in [1, 2],
          consumer_rate: rem(i, 8)
        )

      v = Lab.view(s)
      c = s.totals
      uncertain = if v.publisher.phase == :uncertain, do: 1, else: 0
      assert c.offered == v.publisher_acks + s.publisher_wait + uncertain
      assert c.admitted == v.ready + v.unacked + c.manual_acks + c.auto_settled
      assert c.duplicates + c.suppressed <= c.redelivered + v.publisher.republished
      assert c.lost_without_effect <= c.lost
      s
    end)
  end
end
