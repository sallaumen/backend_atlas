defmodule BackendAtlas.Observatory.Traffic do
  @moduledoc "Sinais reprodutíveis compartilhados pelos cinco serviços em um mesmo ensaio."

  def network(%{online: false}), do: :cut
  def network(%{faults: false}), do: :online

  def network(%{seed: seed, tick: tick}) do
    cond do
      sample("rede/#{seed}/#{tick}", 13) == 0 -> :cut
      rem(tick, 2) == 1 and sample("segmento/#{seed}/#{tick}", 5) == 0 -> :retransmitting
      true -> :online
    end
  end

  def fault(_state, %{poison: true}), do: :before_effect
  def fault(%{faults: false}, _item), do: :none

  def fault(%{seed: seed}, item) do
    case sample("handler/#{seed}/#{item.id}/#{item.tries}", 10) do
      0 -> :before_effect
      1 -> :after_effect
      _ -> :none
    end
  end

  defp sample(value, modulo), do: rem(:erlang.crc32(value), modulo)
end
