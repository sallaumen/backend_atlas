defmodule BackendAtlas.Capacity.RoomCheckpointTest do
  use ExUnit.Case, async: true
  alias BackendAtlas.Capacity.Room

  test "a room recovers the run shown to its first subscriber before the first tick" do
    {pid, key, initial} = Room.join(nil)
    ref = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, :process, ^pid, :killed}

    {replacement, ^key, resumed} = Room.join(key)

    on_exit(fn ->
      DynamicSupervisor.terminate_child(BackendAtlas.CapacitySupervisor, replacement)
    end)

    assert resumed.run_id == initial.run_id
    assert resumed.second == 0
    assert resumed.published == 0
  end

  test "morte da sala mantém relógio, pausa e controles de protocolos na próxima conexão" do
    {pid, key, first} = Room.join(nil)
    assert_receive {:traffic_window, %{second: 1}}, 1800
    saved = Room.control(pid, :play)
    Room.open_study(pid, :sqs)
    Room.study(pid, :sqs, {:visibility, 8})
    ref = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, :process, ^pid, :killed}
    {again, ^key, recovered} = Room.join(key)
    on_exit(fn -> DynamicSupervisor.terminate_child(BackendAtlas.CapacitySupervisor, again) end)
    assert recovered.run_id == first.run_id

    assert {recovered.second, recovered.published, recovered.running} ==
             {saved.second, saved.published, false}

    assert recovered.studies.sqs.visibility == 8
  end

  test "repetir o exemplo reinicia a bancada aberta e ela ainda aceita comandos" do
    {pid, _key, _view} = Room.join(nil)
    on_exit(fn -> DynamicSupervisor.terminate_child(BackendAtlas.CapacitySupervisor, pid) end)
    Room.open_study(pid, :sqs)
    :ok = Room.study(pid, :sqs, {:visibility, 8})
    view = Room.control(pid, :preset)
    assert view.studies.sqs.visibility == 4
    :ok = Room.study(pid, :sqs, {:visibility, 2})
    assert Room.open_study(pid, :sqs).studies.sqs.visibility == 2
  end

  test "a poda mantém os checkpoints de salas pausadas e remove os órfãos vencidos" do
    alias BackendAtlas.Runtime.RoomCheckpoints
    {pid, key, _} = Room.join(nil)
    on_exit(fn -> DynamicSupervisor.terminate_child(BackendAtlas.CapacitySupervisor, pid) end)
    saved = Room.control(pid, :play)
    assert :ets.lookup_element(RoomCheckpoints, key, 2) == {:active, pid}
    stale = "stale-" <> key

    :ets.insert(
      RoomCheckpoints,
      {stale, System.monotonic_time(:millisecond) - :timer.minutes(31), %{}}
    )

    send(RoomCheckpoints, :prune)
    :sys.get_state(RoomCheckpoints)
    assert RoomCheckpoints.recover(key).run_id == saved.run_id
    assert :ets.lookup(RoomCheckpoints, stale) == []
  end
end
