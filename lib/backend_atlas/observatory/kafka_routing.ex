defmodule BackendAtlas.Observatory.KafkaRouting do
  @moduledoc "Partição explícita de cada publicação e atribuição circular exclusiva no grupo da mesa."

  def partition(id, partition_count), do: rem(id - 1, partition_count)

  def assigned(reader, context) do
    for p <- 0..(context.partitions - 1), rem(p, context.workers) + 1 == reader, do: p
  end

  def poll_order(partitions, previous) do
    {before, after_previous} = Enum.split_while(partitions, &(&1 <= previous))
    after_previous ++ before
  end
end
