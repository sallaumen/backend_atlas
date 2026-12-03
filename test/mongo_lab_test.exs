defmodule BackendAtlas.Capacity.MongoLabTest do
  use ExUnit.Case, async: true
  alias BackendAtlas.Capacity.MongoLab, as: Lab

  defp room(second, head, opts \\ []),
    do:
      Map.merge(
        %{run_id: 1, second: second, published: head, consumer_rate: 2, workers: 2, online: true},
        Map.new(opts)
      )

  test "dois cursores observam o mesmo evento e só o que caiu repete o efeito" do
    first = Lab.new(room(0, 0)) |> Lab.advance(room(1, 2)) |> Lab.command({:fail, 1})
    failed = Lab.advance(first, room(2, 4))
    assert %{effects: 3, checkpoint: 2, last_crash: 3, status: :offline} = failed.cursors[1]
    assert %{effects: 4, checkpoint: 4, status: :live} = failed.cursors[2]
    resumed = Lab.command(failed, {:resume, 1}) |> Lab.advance(room(3, 4))
    assert %{effects: 5, duplicates: 1, checkpoint: 4} = resumed.cursors[1]
    assert %{effects: 4, duplicates: 0} = resumed.cursors[2]
    assert resumed == Lab.advance(resumed, room(3, 4))
  end

  test "uma chave gravada com o efeito impede a repetição só no destino protegido" do
    lab =
      Lab.new(room(0, 0))
      |> Lab.command({:deduplicate, 2, true})
      |> Lab.command({:fail, 1})
      |> Lab.command({:fail, 2})
      |> Lab.advance(room(1, 1))

    assert %{effects: 1, pending_key: 1, checkpoint: 0} = lab.cursors[2]
    assert %{effects: 1, pending_key: nil, checkpoint: 0} = lab.cursors[1]

    newest =
      lab
      |> Lab.command({:deduplicate, 1, true})
      |> Lab.command({:resume, 1})
      |> Lab.command({:resume, 2})
      |> Lab.advance(room(2, 1))

    assert %{effects: 2, duplicates: 1, prevented: 0, checkpoint: 1} = newest.cursors[1]
    assert %{effects: 1, duplicates: 0, prevented: 1, checkpoint: 1} = newest.cursors[2]
  end

  test "um token deve estar no oplog para retomar e aumentar a janela não ressuscita histórico" do
    lab = Lab.new(room(0, 0)) |> Lab.command({:window, 12}) |> Lab.advance(room(1, 2))
    lab = Lab.command(lab, {:pause, 1}) |> Lab.advance(room(2, 14, consumer_rate: 20))
    assert lab.oldest == 3
    assert lab.cursors[2].checkpoint == 14
    assert %{oldest: 3, head: 14} = Lab.command(lab, {:window, 240})
    lost = Lab.command(lab, {:resume, 1})
    assert %{status: :lost, checkpoint: 2} = lost.cursors[1]
    assert Lab.advance(lost, room(3, 15)).cursors[1] == lost.cursors[1]
    fresh = Lab.command(lost, {:fresh, 1}) |> Lab.advance(room(3, 15))
    assert %{status: :live, checkpoint: 15, effects: 3, skipped: 12} = fresh.cursors[1]
    assert %{checkpoint: 15, skipped: 0} = fresh.cursors[2]
  end

  test "um cursor em dia com 100/s atravessa mais eventos por segundo que o tamanho da janela" do
    lab = Lab.new(room(0, 0)) |> Lab.command({:window, 12}) |> Lab.command({:pause, 2})
    lab = Lab.advance(lab, room(1, 100, consumer_rate: 100))
    assert %{oldest: 89, head: 100} = lab
    assert %{status: :live, checkpoint: 100, effects: 100} = lab.cursors[1]
    assert %{status: :lost, checkpoint: 0, effects: 0} = Lab.command(lab, {:resume, 2}).cursors[2]
  end

  test "um cursor novo começa no fim; o corte geral respeita a pausa individual" do
    initialized = Lab.new(room(5, 10, workers: 1))
    assert %{effects: 0, checkpoint: 10} = initialized.cursors[1]
    added = Lab.advance(initialized, room(5, 10)) |> Lab.command({:pause, 1})
    cut = Lab.advance(added, room(6, 14, online: false))
    assert cut.cursors[2].status == :offline
    back = Lab.advance(cut, room(7, 14))
    assert %{status: :offline, checkpoint: 10} = back.cursors[1]
    assert %{status: :live, effects: 2, checkpoint: 12} = back.cursors[2]

    assert %{cursors: %{1 => %{checkpoint: 0}}, head: 0} =
             Lab.advance(back, room(0, 0, run_id: 2))
  end
end
