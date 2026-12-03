defmodule BackendAtlas.Brokers.KafkaConsumer do
  @moduledoc "brod subscriber callback. The manual lab processes one record per click, then leaves the group."
  @behaviour :brod_group_subscriber_v2
  alias BackendAtlas.Brokers.Order
  require Record

  Record.defrecord(
    :message,
    :kafka_message,
    Record.extract(:kafka_message, from_lib: "kafka_protocol/include/kpro_public.hrl")
  )

  @impl true
  def init(%{partition: partition}, args), do: {:ok, Map.put(args, :partition, partition)}

  @impl true
  def handle_message(_record, :done), do: {:ok, :done}

  def handle_message(record, %{owner: owner, ref: ref, mode: mode, partition: partition}) do
    result = decode(record, partition)
    send(owner, {ref, result})

    case {mode, result} do
      {:finish, {:ok, _receipt}} -> {:ok, :commit, :done}
      _ -> {:ok, :done}
    end
  end

  def decode(message(offset: offset, value: body), partition) do
    with {:ok, receipt} <- Order.receipt(body) do
      {:ok, Map.merge(receipt, %{partition: partition, offset: offset})}
    end
  end
end
