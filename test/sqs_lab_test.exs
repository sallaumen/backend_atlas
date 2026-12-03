defmodule BackendAtlas.Capacity.SqsLabTest do
  use ExUnit.Case, async: true
  alias BackendAtlas.Capacity.SqsLab

  defp room(second, opts \\ []) do
    Map.merge(
      %{
        second: second,
        online: true,
        workers: 2,
        consumer_rate: 2,
        window_ids: [%{id: second * 10 + 1}]
      },
      Map.new(opts)
    )
  end

  defp until_sec(model, last),
    do: Enum.reduce((model.second + 1)..last//1, model, &SqsLab.advance(&2, room(&1)))

  test "a fila saudável exclui a amostra uma vez e observa o tempo de leitura do desfecho" do
    lab = SqsLab.new(room(0)) |> until_sec(3)

    assert {lab.sample, lab.status, lab.effects, lab.deletes, lab.receives} ==
             {11, :deleted, 1, 1, 1}

    assert until_sec(lab, 5).sample == 11
    assert until_sec(lab, 6).sample == 61
  end

  test "handler demorado concorre com outra recepção e um recibo obsoleto não exclui o ID" do
    first =
      SqsLab.new(room(0))
      |> SqsLab.command({:work, 4})
      |> SqsLab.command({:visibility, 2})
      |> until_sec(3)

    assert Enum.map(first.receipts, &{&1.number, &1.worker}) == [{1, 1}, {2, 2}]
    fixed = first |> SqsLab.command({:visibility, 8}) |> until_sec(9)
    assert fixed.status == :deleted
    assert {fixed.effects, fixed.deletes, fixed.receives} == {3, 1, 3}

    assert Enum.map(
             fixed.attempts,
             &{&1.number, &1.start, &1.expires, &1.finished_at, &1.outcome}
           ) ==
             [{1, 1, 3, 5, :stale}, {2, 3, 5, 7, :stale}, {3, 5, 13, 9, :deleted}]

    assert Enum.any?(fixed.recent, &(&1.event == :stale and &1.receipt == 1))
  end

  test "o limite de recepções termina na DLQ da fila e a negação do SNS ocorre antes da primeira leitura" do
    lab =
      SqsLab.new(room(0))
      |> SqsLab.command({:handler, :broken})
      |> SqsLab.command({:max_receives, 2})
      |> until_sec(9)

    assert {lab.status, lab.sqs_dlq, lab.sns_dlq, lab.receives, lab.effects} ==
             {:sqs_dlq, 1, 0, 2, 0}

    denied = lab |> SqsLab.command({:subscription, :denied}) |> until_sec(12)
    assert {denied.status, denied.sqs_dlq, denied.sns_dlq, denied.receives} == {:sns_dlq, 1, 1, 0}
  end

  test "desconectar encerra os handlers, mantém a invisibilidade e não envia duas vezes no mesmo tick" do
    run = SqsLab.new(room(0)) |> until_sec(1)
    stopped = SqsLab.advance(run, room(1, online: false))
    assert stopped.receipts == []
    assert stopped.lease_until == 5
    assert stopped == SqsLab.advance(stopped, room(1, online: false))
    again = until_sec(stopped, 5)
    assert again.receives == 2
    assert again.effects == 0
  end

  test "heartbeat válido evita a recepção duplicada e só estende enquanto o dono trabalha" do
    warm =
      SqsLab.new(room(0))
      |> SqsLab.command({:work, 4})
      |> SqsLab.command({:visibility, 2})
      |> SqsLab.command({:heartbeat, true})
      |> until_sec(3)

    assert warm.receives == 1
    assert warm.lease_until == 5
    assert [%{initial_expiry: 3, expires: 5}] = warm.attempts
    assert Enum.count(warm.recent, &(&1.event == :extend)) == 2
    done = until_sec(warm, 5)
    assert {done.effects, done.deletes, done.receives} == {1, 1, 1}

    off =
      SqsLab.advance(warm, room(3, online: false))
      |> SqsLab.advance(room(4, online: false))
      |> SqsLab.advance(room(5, online: false))

    assert off.status == :visible
    assert off.effects == 0
    assert Enum.count(off.recent, &(&1.event == :extend)) == 2
  end
end
