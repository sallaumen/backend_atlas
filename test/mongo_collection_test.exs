defmodule BackendAtlas.Capacity.MongoLab.CollectionTest do
  use ExUnit.Case, async: true
  alias BackendAtlas.Capacity.MongoLab, as: Lab
  alias BackendAtlas.Capacity.MongoLab.Collection

  defp room(t, h, rate \\ 4) do
    %{run_id: 41, second: t, published: h, consumer_rate: rate, workers: 2, online: true}
  end

  test "o token de invalidate retido rejeita resumeAfter e permite startAfter em uma nova geração" do
    lab = Lab.new(room(0, 0)) |> Lab.advance(room(1, 4))
    armed = Lab.command(lab, :recreate)
    assert Lab.advance(armed, room(2, 4)).collection.armed
    assert Collection.current(Lab.command(armed, :recreate)).generation == 1
    rotated = Lab.advance(armed, room(2, 8))
    assert %Collection{armed: false, generation: 2, latest: {1, 4}} = rotated.collection

    for {_id, cursor} <- rotated.cursors do
      assert %{checkpoint: 4, status: :invalidated, effects: 4, invalidate: 1} = cursor
      assert Lab.token_valid?(rotated, cursor)
    end

    refused = Lab.command(rotated, {:resume, 1})
    assert %{attempt: :rejected, status: :invalidated} = refused.cursors[1]
    opened = Lab.command(refused, {:start_after, 1})
    assert %{generation: 2, invalidate: 1, status: :live} = opened.cursors[1]
    read = Lab.advance(opened, room(3, 8))

    assert %{generation: 2, invalidate: nil, checkpoint: 8, effects: 8, duplicates: 0} =
             read.cursors[1]

    assert %{status: :invalidated, effects: 4} = read.cursors[2]
  end

  test "ambas as estratégias precisam de histórico; abrir no fim só observa as próximas escritas" do
    rotated =
      Lab.new(room(0, 0))
      |> Lab.command({:window, 12})
      |> Lab.command(:recreate)
      |> Lab.advance(room(1, 4))

    assert Lab.token_valid?(rotated, rotated.cursors[1])
    old = Lab.advance(rotated, room(2, 12))
    refute Lab.token_valid?(old, old.cursors[1])
    expanded = Lab.command(old, {:window, 240})
    refute Lab.token_valid?(expanded, expanded.cursors[1])
    lost = Lab.command(expanded, {:start_after, 1})
    assert %{status: :lost, attempt: :expired, effects: 0} = lost.cursors[1]
    again = Lab.command(lost, {:fresh, 1}) |> Lab.advance(room(3, 14))
    assert %{generation: 2, checkpoint: 14, skipped: 12, effects: 2} = again.cursors[1]
  end

  test "um cursor atrasado percorre cada drop em ordem antes dos dados da próxima coleção" do
    lab = Lab.new(room(0, 0)) |> Lab.command({:pause, 1}) |> Lab.advance(room(1, 2))

    lab =
      Lab.command(lab, :recreate)
      |> Lab.advance(room(2, 3))
      |> Lab.command(:recreate)
      |> Lab.advance(room(3, 4))

    assert lab.collection.generation == 3
    resumed = Lab.command(lab, {:resume, 1}) |> Lab.advance(room(4, 4))
    assert %{checkpoint: 2, effects: 2, invalidate: 1} = resumed.cursors[1]
    second = Lab.command(resumed, {:start_after, 1}) |> Lab.advance(room(5, 4))
    assert %{checkpoint: 3, effects: 3, invalidate: 2} = second.cursors[1]
    third = Lab.command(second, {:start_after, 1}) |> Lab.advance(room(6, 4))
    assert %{checkpoint: 4, effects: 4, invalidate: nil} = third.cursors[1]
    assert Lab.advance(third, room(6, 4)) == third
  end

  test "uma queda antes do primeiro checkpoint na nova coleção conserva o token de invalidate" do
    invalid = Lab.new(room(0, 0)) |> Lab.command(:recreate) |> Lab.advance(room(1, 1))

    opened =
      Lab.command(invalid, {:start_after, 1})
      |> Lab.command({:fail, 1})
      |> Lab.advance(room(2, 1))

    assert %{status: :offline, effects: 1, invalidate: 1} = opened.cursors[1]
    refused = Lab.command(opened, {:resume, 1})
    assert %{status: :offline, attempt: :rejected} = refused.cursors[1]
    recovered = Lab.command(refused, {:start_after, 1}) |> Lab.advance(room(3, 1))

    assert %{status: :live, duplicates: 1, effects: 2, checkpoint: 1, invalidate: nil} =
             recovered.cursors[1]
  end

  test "o diário de drops retidos permanece limitado à janela sob recriação contínua" do
    initial = Lab.new(room(0, 0)) |> Lab.command({:window, 12})

    final =
      Enum.reduce(1..300, initial, fn n, lab ->
        lab |> Lab.command(:recreate) |> Lab.advance(room(n, n))
      end)

    assert final.collection.generation == 301
    assert map_size(final.collection.boundaries) == 11
    assert final.cursors[1].invalidate == 1
    refute Lab.token_valid?(final, final.cursors[1])
  end

  test "estado quente anterior ao ensaio inclui a geração original e cursores novos já veem a atual" do
    lab = Lab.new(room(0, 0))

    older =
      lab
      |> Map.delete(:collection)
      |> Map.update!(:cursors, fn cs ->
        Map.new(cs, fn {k, c} -> {k, Map.drop(c, [:generation, :invalidate, :attempt])} end)
      end)

    rotated = older |> Lab.command(:recreate) |> Lab.advance(room(1, 2))
    with_new = Lab.advance(rotated, %{room(1, 2) | workers: 3})
    assert %{generation: 2, checkpoint: 2, effects: 0, status: :live} = with_new.cursors[3]
  end
end
