defmodule BackendAtlas.Capacity.RabbitDlxTest do
  use ExUnit.Case, async: true
  alias BackendAtlas.Capacity.RabbitLab.DeadLetterPath, as: Path

  test "a volta do destino drena as rejeições já retidas mesmo sem novas entradas" do
    for failure <- [:unbound, :unavailable] do
      state = Path.destination(%Path{}, failure)
      down = Enum.reduce([21, 31, 41], state, &Path.advance(&2, &1, true))

      assert %{
               observed: 3,
               default_lost: 3,
               last_loss: 41,
               safe_copies: 0,
               first_pending: 21,
               pending: 3
             } = down

      up = down |> Path.destination(:available) |> Path.advance(nil, true)
      assert %{observed: 3, confirmed: 3, safe_copies: 3, default_copies: 0, pending: 0} = up
    end
  end

  test "um confirm interno perdido pode repetir a mesma chave enquanto a fila termina com todos os IDs" do
    state = %Path{} |> Path.arm() |> Path.advance(7, true)
    assert %{safe_copies: 1, confirmed: 0, pending: 1, uncertain: 7} = state
    state = state |> Path.destination(:unavailable) |> Path.advance(8, true)
    assert state.pending == 2
    assert Path.advance(state, 9, false) == state
    up = state |> Path.destination(:available) |> Path.advance(9, true)
    assert %{safe_copies: 4, confirmed: 3, duplicates: 1, last_repeat: 7, pending: 0} = up
    assert up.default_lost == 1 and up.default_copies == 2
  end

  test "a sonda respeita canais e cotas locais; o consumidor interno tenta novamente sozinho" do
    alias BackendAtlas.Capacity.RabbitLab
    room = %{run_id: 1, second: 0, published: 0, workers: 2, consumer_rate: 0, online: true}

    lab =
      room
      |> RabbitLab.new()
      |> RabbitLab.command({:reader_rate, 1, 3})
      |> RabbitLab.command({:dlx_destination, :unavailable})

    first = RabbitLab.advance(lab, %{room | second: 1, published: 4})
    assert %{observed: 1, pending: 1} = RabbitLab.dlx(first)

    closed =
      first
      |> RabbitLab.command({:connection, 1, false})
      |> RabbitLab.command({:connection, 2, false})

    recovered =
      closed
      |> RabbitLab.command({:dlx_destination, :available})
      |> RabbitLab.advance(%{room | second: 2, published: 8})

    assert %{observed: 1, pending: 0, confirmed: 1} = RabbitLab.dlx(recovered)
  end

  test "milhares de cortes e confirmações conservam a massa e o ID incerto" do
    Enum.reduce(1..6000, %Path{}, fn n, prev ->
      armed = if rem(n, 6) == 0, do: Path.arm(prev), else: prev
      status = Enum.at([:unavailable, :unbound, :available, :available], rem(n, 4))

      state =
        armed
        |> Path.destination(status)
        |> Path.advance(if(rem(n, 3) == 0, do: nil, else: n), rem(n, 19) != 0)

      assert state.default_lost + state.default_copies == state.observed
      assert state.pending + state.confirmed == state.observed

      assert state.safe_copies ==
               state.confirmed + state.duplicates + if(state.uncertain, do: 1, else: 0)

      assert is_nil(state.first_pending) == (state.pending == 0)
      state
    end)
  end
end
