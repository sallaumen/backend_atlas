defmodule BackendAtlas.Capacity.RoomTest do
  use ExUnit.Case, async: true
  alias BackendAtlas.Capacity.Room

  test "a navegação retoma a mesma fonte e pausar invalida o pulso anterior" do
    {room, key, initial} = Room.join(nil)
    on_exit(fn -> DynamicSupervisor.terminate_child(BackendAtlas.CapacitySupervisor, room) end)
    assert initial.running
    refute Room.control(room, :play).running
    assert %{producer_rate: 13} = Room.control(room, {:producer_rate, 13})
    refute Room.control(room, :link).online
    assert Room.control(room, :link).online
    send(room, {:window, make_ref()})
    assert {^room, ^key, %{running: false, second: 0, producer_rate: 13}} = Room.join(key)
    assert %{running: false, producer_rate: 13, published: 0} = reset = Room.control(room, :reset)
    refute reset.run_id == initial.run_id
    assert %{running: true, producer_rate: 10} = Room.control(room, :preset)
    assert_receive {:traffic_window, %{second: 1, published: 10, rows: rows}}, 2_500
    assert %{consumed: 4, backlog: 6} = Enum.find(rows, &(&1.id == :kafka))
  end

  test "duas abas novas recebem fontes independentes" do
    {a, key_a, _} = Room.join(nil)
    {b, key_b, _} = Room.join("chave inválida")

    on_exit(fn ->
      Enum.each([a, b], &DynamicSupervisor.terminate_child(BackendAtlas.CapacitySupervisor, &1))
    end)

    refute key_a == key_b
    refute Room.control(a, :play).running
    assert {^b, ^key_b, %{running: true}} = Room.join(key_b)
  end
end
