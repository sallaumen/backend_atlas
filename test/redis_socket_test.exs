defmodule BackendAtlas.Capacity.RedisSocketTest do
  use ExUnit.Case, async: true
  alias BackendAtlas.Capacity.RedisLab
  alias BackendAtlas.Capacity.RedisLab.OutputBuffer

  defp room(t, published, rate \\ 2),
    do: %{second: t, published: published, consumer_rate: rate, online: true, workers: 2}

  test "socket parado derruba somente a sonda e a retomada não repete os IDs perdidos" do
    lab = RedisLab.new(room(0, 0)) |> RedisLab.command({:socket_rate, 0})
    down = Enum.reduce(1..3, lab, &RedisLab.advance(&2, room(&1, &1 * 6)))

    assert %{
             open: false,
             server: 0,
             client: 0,
             server_discard: 16,
             last_trip: %{second: 3, discarded: 16, id: 16, absent: 2}
           } = down.output

    assert down.clients[2].handled == 6
    absent = RedisLab.advance(down, room(4, 24))
    assert absent.output.missed == 8

    back =
      absent
      |> RedisLab.command({:socket_rate, :unlimited})
      |> RedisLab.command(:socket_reconnect)
      |> RedisLab.advance(room(5, 30))

    assert %{open: true, last_id: 30, transferred: 6, processed: 2, client: 4, server: 0} =
             back.output
  end

  test "a fila do handler permanece no cliente e drena mesmo depois do corte do servidor" do
    fast = OutputBuffer.advance(%OutputBuffer{}, 12, room(1, 12, 0))
    assert fast.client == 12 and fast.server == 0
    down = fast |> OutputBuffer.configure(0) |> OutputBuffer.advance(18, room(2, 30, 3))
    assert down.open == false
    assert down.client == 9 and down.processed == 3
    next = OutputBuffer.advance(down, 0, room(3, 30, 3))
    assert next.client == 6 and next.processed == 6
  end

  test "o corte no interior da rajada distingue saída descartada e IDs publicados na ausência" do
    state =
      %OutputBuffer{} |> OutputBuffer.configure(0) |> OutputBuffer.advance(100, room(1, 100))

    assert %{server_discard: 16, missed: 84, last_trip: %{id: 16, absent: 84}} = state
  end

  test "a cada janela preserva a contabilidade sob cortes e mudanças de ritmo" do
    Enum.reduce(1..2000, {%OutputBuffer{}, 0}, fn n, {old, published} ->
      rate = Enum.at(OutputBuffer.rates(), rem(n, 7))
      before = if rem(n, 9) == 0, do: OutputBuffer.reconnect(old), else: old
      arrivals = rem(n, 29)

      state =
        before
        |> OutputBuffer.configure(rate)
        |> OutputBuffer.advance(arrivals, room(n, published + arrivals, rem(n, 8)))

      assert state.offered ==
               state.server + state.transferred + state.missed + state.server_discard

      assert state.transferred == state.processed + state.client
      assert state.server < OutputBuffer.limit()
      {state, published + arrivals}
    end)
  end
end
