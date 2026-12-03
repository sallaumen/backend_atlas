defmodule BackendAtlas.Capacity.RabbitLab.ReaderCapacityTest do
  use ExUnit.Case, async: true
  alias BackendAtlas.Capacity.RabbitLab, as: Lab
  alias BackendAtlas.Capacity.RabbitLab.ReaderCapacity

  defp room(second, published, rate \\ 4),
    do: %{
      run_id: 2,
      second: second,
      published: published,
      consumer_rate: rate,
      workers: 2,
      online: true
    }

  defp run(prefetch) do
    Lab.new(room(0, 0))
    |> Lab.command({:prefetch, prefetch})
    |> Lab.command({:reader_rate, 1, 0})
    |> Lab.command({:reader_rate, 2, 8})
    |> Lab.advance(room(1, 8))
  end

  test "um prefetch alto reserva metade da rajada em C1 e C2 fica ocioso" do
    high = run(8) |> Lab.advance(room(2, 8))
    low = Enum.reduce(2..8, run(1), fn n, state -> Lab.advance(state, room(n, 8)) end)

    assert %{
             ready: 0,
             worker_ceiling: 8,
             worker_measured: 0,
             imbalance: %{buffered: [1], spare: [2], count: 4}
           } = Lab.view(high)

    assert %{ready: 0, worker_ceiling: 1, imbalance: %{buffered: [1], spare: [2], count: 1}} =
             Lab.view(low)

    assert [%{buffered: 4, unacked: 4}, %{worked: 0}] = Lab.view(high).readers
    assert high.totals.effects == 4
    assert low.totals.effects == 7

    reduced = Lab.command(high, {:prefetch, 1})
    assert [%{buffered: 4, unacked: 4} | _] = Lab.view(reduced).readers

    recovered =
      reduced
      |> Lab.command({:connection, 1})
      |> Lab.command({:prefetch, 8})
      |> Lab.advance(room(3, 8))

    assert recovered.totals.redelivered == 4
    assert recovered.totals.effects == 8
    assert recovered.totals.duplicates == 0
    assert recovered.totals.admitted == Lab.view(recovered).unacked + recovered.totals.manual_acks
  end

  test "reconfigurar e retirar um canal preserva a medição da última janela" do
    state = run(8)
    assert Lab.view(state).worker_measured == 4
    closed = Lab.command(state, {:connection, 2})
    assert [%{worked: 0}, %{online: false, worked: 4, ceiling: 0}] = Lab.view(closed).readers

    shrunk = Lab.advance(closed, %{room(1, 8) | workers: 1})
    assert Lab.view(shrunk).worker_measured == 4
    assert Lab.view(Lab.advance(shrunk, %{room(2, 8) | workers: 1})).worker_measured == 0
  end

  test "o mesmo total sem ACK pode significar buffer intacto ou lote que já passou pelo handler" do
    state = run(8)

    assert %{waiting: 1, processed: 2, count: 4} =
             ReaderCapacity.credit_contrast(Lab.view(state).readers)

    drained = Lab.advance(state, room(2, 8))
    refute ReaderCapacity.credit_contrast(Lab.view(drained).readers)
    refute ReaderCapacity.credit_contrast(Lab.view(Lab.command(state, {:mode, :auto})).readers)
  end

  test "cota própria é opcional e estimativa respeita canal, maioria, modo e retenção de ACK" do
    state = Lab.new(room(0, 0, 2))
    state = put_in(state.readers[1], Map.delete(state.readers[1], :rate_override))
    changed = state |> Lab.command({:reader_rate, 2, 9}) |> Lab.advance(room(0, 0, 5))

    assert [%{override: nil, rate: 5, ceiling: 4}, %{override: 9, rate: 9, ceiling: 4}] =
             Lab.view(changed).readers

    assert Lab.view(Lab.command(changed, :hold)).worker_ceiling == 0
    auto = changed |> Lab.command({:mode, :auto}) |> Lab.command({:connection, 1})
    assert Lab.view(auto).worker_ceiling == 9
    down = auto |> Lab.command({:replica, 1}) |> Lab.command({:replica, 2})
    assert Lab.view(down).worker_ceiling == 0

    restored =
      auto |> Lab.command({:reader_rate, 2, :global}) |> Lab.command({:reader_rate, 2, 101})

    assert Lab.view(restored).worker_ceiling == 5
  end
end
