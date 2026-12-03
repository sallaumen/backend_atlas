defmodule BackendAtlas.Capacity.RedisLabTest do
  use ExUnit.Case, async: true
  alias BackendAtlas.Capacity.RedisLab

  defp room(sec, sent, opts \\ []),
    do:
      Map.merge(
        %{second: sec, published: sent, online: true, workers: 2, consumer_rate: 2},
        Map.new(opts)
      )

  test "duas notificações com o mesmo ID sem retentativa" do
    lab =
      RedisLab.new(room(0, 0))
      |> RedisLab.command({:mode, 1, :both})
      |> RedisLab.advance(room(1, 3))

    a = lab.clients[1]
    assert {a.messages, a.patterns, a.overlaps, a.pending, a.handled} == {2, 3, 2, 3, 2}
    assert Enum.find(lab.recent, &(&1.id == 1)).clients == [{1, true, 1, 1}, {2, true, 0, 1}]
  end

  test "retorno não recupera histórico e a queda do cliente não interrompe o vizinho" do
    warm = RedisLab.new(room(0, 0)) |> RedisLab.advance(room(1, 10))
    off = warm |> RedisLab.command({:connected, 1, false}) |> RedisLab.advance(room(2, 20))
    assert {off.clients[1].discarded, off.clients[1].pending, off.clients[1].missed} == {3, 0, 5}
    again = off |> RedisLab.command({:connected, 1, true}) |> RedisLab.advance(room(3, 20))
    assert again.clients[1].handled == 2
    assert again.clients[2].handled == 6
    assert RedisLab.advance(again, room(3, 20)) == again
  end

  test "iniciar tarde considera somente novas publicações e congelar a origem deixa o cliente drenar" do
    lab = RedisLab.new(room(256, 2561)) |> RedisLab.advance(room(257, 2562))
    assert lab.clients[1].messages == 0
    assert lab.clients[2].patterns == 1
    assert [%{id: 2562}] = lab.recent
  end

  test "retirar descarta a fila local e conserva os contadores nas gerações de A2" do
    lab =
      RedisLab.new(room(0, 0))
      |> RedisLab.command({:mode, 2, :both})
      |> RedisLab.advance(room(1, 10))

    assert %{pending: 13, handled: 2, messages: 5, patterns: 10} = lab.clients[2]
    first = Enum.find(lab.recent, &(&1.id == 1))
    assert %{second: 1, generations: %{2 => 1}} = first

    shrunk = RedisLab.advance(lab, room(1, 10, workers: 1))
    assert %{generation: 1, discarded: 13, pending: 0, handled: 2} = shrunk.retired[2]
    refute Map.has_key?(shrunk.clients, 2)
    assert RedisLab.advance(shrunk, room(1, 10, workers: 1)) == shrunk

    absent = RedisLab.advance(shrunk, room(2, 12, workers: 1))
    assert absent.retired[2] == shrunk.retired[2]
    assert Enum.find(absent.recent, &(&1.id == 11)).clients == [{1, true, 1, 0}]

    back = RedisLab.advance(absent, room(2, 12))
    assert back.retired == %{}

    assert %{
             generation: 2,
             connected: true,
             mode: :both,
             handled: 2,
             pending: 0,
             discarded: 13,
             last_handled: 0,
             last_received: 0
           } = back.clients[2]

    next = RedisLab.advance(back, room(3, 13))
    client = next.clients[2]
    assert client.messages + client.patterns == client.handled + client.pending + client.discarded
    assert %{second: 3, generations: %{2 => 2}} = hd(next.recent)
    assert first in next.recent
  end

  test "atualiza um checkpoint anterior às gerações sem apagar atividade existente" do
    lab = RedisLab.new(room(0, 0)) |> RedisLab.advance(room(1, 3))

    old =
      lab
      |> Map.delete(:retired)
      |> Map.update!(:clients, fn clients ->
        Map.new(clients, fn {id, c} -> {id, Map.delete(c, :generation)} end)
      end)

    active = RedisLab.advance(old, room(1, 3))
    assert active.retired == %{}
    retired = RedisLab.advance(active, room(1, 3, workers: 1))
    restored = RedisLab.advance(retired, room(1, 3))
    assert %{generation: 2, discarded: 1, handled: 2} = restored.clients[2]
  end
end
