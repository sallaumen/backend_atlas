defmodule BackendAtlas.Runtime.RunCacheTest do
  use ExUnit.Case, async: true

  alias BackendAtlas.Observatory.Flow
  alias BackendAtlas.Runtime.RunCache

  test "cada remontagem abre um ensaio independente a partir do último ciclo salvo" do
    store = start_supervised!({RunCache, name: __MODULE__})
    {first, empty} = RunCache.open(nil, store)
    running = empty |> Flow.command(:burst) |> Flow.step()
    :ok = RunCache.save(first, running, store)
    {second, ^running} = RunCache.open(first, store)
    {third, ^running} = RunCache.open(first, store)
    assert MapSet.size(MapSet.new([first, second, third])) == 3

    :ok = RunCache.save(second, Flow.step(running), store)
    assert {_key, ^running} = RunCache.open(third, store)
    assert {_key, ^empty} = RunCache.open("inexistente", store)
  end
end
