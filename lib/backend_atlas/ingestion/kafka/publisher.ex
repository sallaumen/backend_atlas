defmodule BackendAtlas.Ingestion.Kafka.Publisher do
  @moduledoc "Publishes reservations to the order’s partition and waits for the broker to confirm each write."
  alias BackendAtlas.Ingestion.Kafka.Client
  @topic "atlas.reservas.v1"
  def topic, do: @topic

  def publish(entries) do
    Enum.reduce_while(entries, {:ok, 0}, fn {_id, order, body}, {:ok, count} ->
      partition = :erlang.phash2(order, 3)

      case Client.publish_to(@topic, partition, order, body) do
        {:ok, offset} when is_integer(offset) -> {:cont, {:ok, count + 1}}
        {:error, reason} -> {:halt, {:error, %{confirmed: count, reason: reason}}}
      end
    end)
  end
end
