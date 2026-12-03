defmodule BackendAtlas.Capacity.DeliveryTagTest do
  use ExUnit.Case, async: true
  alias BackendAtlas.Capacity.RabbitLab
  alias BackendAtlas.Capacity.RabbitLab.{Copies, Trace}

  defp room(t, sent, workers \\ 1),
    do: %{second: t, published: sent, workers: workers, online: true, consumer_rate: 2, run_id: 1}

  test "M001 mantém o ID e recebe a primeira tag de cada uma de duas aberturas do canal" do
    lab =
      room(0, 0) |> RabbitLab.new() |> RabbitLab.command(:hold) |> RabbitLab.advance(room(1, 2))

    back =
      lab
      |> RabbitLab.command({:connection, 1, false})
      |> RabbitLab.command({:connection, 1, true})

    changed =
      back
      |> RabbitLab.command(:hold)
      |> RabbitLab.advance(room(2, 2))
      |> RabbitLab.advance(room(3, 2))

    assert changed.trace.id == 1

    deliveries =
      for e <- changed.trace.events,
          e.kind in [:deliver, :redeliver, :basic_ack],
          do: {e.kind, e.delivery}

    assert deliveries == [
             {:deliver, %{epoch: 1, tag: 1}},
             {:redeliver, %{epoch: 2, tag: 1}},
             {:basic_ack, %{epoch: 2, tag: 1}}
           ]
  end

  test "o contador considera a posição do ID no lote e em relação às entregas anteriores" do
    track = %Trace{id: 40, place: :ready, cohort: :fresh, rank: 2}

    moved =
      Trace.deliver(track, %Copies{effected: 1, retry: 1, fresh: 3}, %Copies{}, 2, :manual, 20, %{
        last: 10,
        epoch: 3
      })

    assert moved.delivery == %{tag: 14, epoch: 3}
    assert hd(moved.events).reader == 2
  end

  test "remover um leitor e restaurá-lo conserva a história de canais em quatro posições" do
    lab = room(0, 0, 2) |> RabbitLab.new() |> RabbitLab.advance(room(1, 10, 2))
    assert lab.tags[1].last > 0 and lab.tags[2].last > 0
    lab = lab |> RabbitLab.advance(room(1, 10, 1)) |> RabbitLab.advance(room(1, 10, 2))
    assert lab.tags[1].epoch == 1
    assert lab.tags[2] == %{epoch: 2, open: true, last: 0}
    assert map_size(lab.tags) == 2
  end
end
