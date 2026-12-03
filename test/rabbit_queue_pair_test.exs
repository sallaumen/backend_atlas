defmodule BackendAtlas.Capacity.RabbitLab.QueuePairTest do
  use ExUnit.Case, async: true
  alias BackendAtlas.Capacity.RabbitLab
  alias BackendAtlas.Capacity.RabbitLab.QueuePair

  defp nodes(ids), do: MapSet.new(ids)

  test "tirar o host pausa somente classic; tirar a maioria pausa quorum, sem apagar o backlog" do
    pair = QueuePair.new(0, 400, nodes([1, 2, 3])) |> QueuePair.advance(4, 0)
    assert %{classic: %{confirms: 4, acks: 0}, quorum: %{confirms: 4, acks: 0}, leader: 1} = pair

    down = pair |> QueuePair.set_nodes(nodes([2, 3])) |> QueuePair.advance(2, 1)
    assert down.leader == 2
    assert [classic, quorum] = QueuePair.rows(down)
    assert %{serving: false, in_queue: 4, in_publisher: 2, confirms: 4, acks: 0} = classic
    assert %{serving: true, in_queue: 5, in_publisher: 0, confirms: 6, acks: 1} = quorum

    assert [%{role: :host, last: 404, online: false}, %{member: false}, %{member: false}] =
             classic.copies

    assert [%{last: 404}, %{role: :leader, last: 406}, %{last: 406}] = quorum.copies

    only_host = down |> QueuePair.set_nodes(nodes([1])) |> QueuePair.advance(3, 2)
    assert only_host.leader == nil

    assert [
             %{serving: true, in_queue: 7, in_publisher: 0},
             %{serving: false, in_queue: 5, in_publisher: 3}
           ] =
             QueuePair.rows(only_host)

    recovered = only_host |> QueuePair.set_nodes(nodes([1, 3])) |> QueuePair.advance(0, 1)
    assert recovered.leader == 3
    assert [%{confirms: 9, acks: 3}, %{confirms: 9, acks: 2}] = QueuePair.rows(recovered)
    assert %{1 => 9, 2 => 6, 3 => 9} = recovered.replica_commits
  end

  test "membro que retorna continua atrasado até uma janela de sincronização, mesmo se o produtor estiver em zero" do
    pair = QueuePair.new(0, 0, nodes([1, 2, 3])) |> QueuePair.advance(1, 0)

    waiting =
      pair
      |> QueuePair.set_nodes(nodes([1, 2]))
      |> QueuePair.advance(5, 0)
      |> QueuePair.set_nodes(nodes([1, 2, 3]))

    [classic, quorum] = QueuePair.rows(waiting)
    assert %{last: 1, behind: 5, online: true} = Enum.at(quorum.copies, 2)
    assert %{member: false, last: nil, behind: nil} = Enum.at(classic.copies, 2)
    [_, synced] = waiting |> QueuePair.advance(0, 0) |> QueuePair.rows()
    assert %{last: 6, behind: 0} = Enum.at(synced.copies, 2)
  end

  test "uma bancada aberta antes desta comparação cria as filas novas no seu ponto atual" do
    room = %{run_id: 1, second: 5, published: 12, workers: 1, online: true, consumer_rate: 2}
    old = RabbitLab.new(room) |> Map.delete(:availability)
    assert %{since: 5, offered: 0, source_start: 12} = RabbitLab.view(old).availability
    advanced = RabbitLab.advance(old, %{room | second: 6, published: 14})
    assert %{offered: 2, classic: %{confirms: 2}, quorum: %{confirms: 2}} = advanced.availability
    assert RabbitLab.advance(advanced, %{room | second: 6, published: 14}) == advanced
  end
end
