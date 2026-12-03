defmodule BackendAtlas.Ingestion.Kafka.Client do
  @moduledoc "Publishes with acknowledgements from all in-sync replicas and returns the assigned offset."
  @endpoints [{~c"127.0.0.1", 9092}]
  @client :atlas_kafka
  @connection [connect_timeout: 2_000, request_timeout: 4_000]

  def publish_to(topic, partition, key, body) do
    with :ok <- client(),
         :ok <- :brod.start_producer(@client, topic, required_acks: -1, max_retries: 1),
         {:ok, ref} <- :brod.produce(@client, topic, partition, key, body),
         do: :brod.sync_produce_request_offset(ref, 5_000)
  end

  defp client, do: :brod.start_client(@endpoints, @client, @connection)
end
