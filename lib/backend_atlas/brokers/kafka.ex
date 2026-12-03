defmodule BackendAtlas.Brokers.Kafka do
  @moduledoc "Publishes, consumes with a group, and reads a specific offset from the local topic."
  alias BackendAtlas.Brokers.KafkaConsumer
  alias BackendAtlas.Ingestion.Kafka.Client

  @endpoints [{~c"127.0.0.1", 9092}]
  @topic "atlas.pedidos"
  @group "atlas-estudo"
  @partition 0
  @client :atlas_kafka
  @connection [connect_timeout: 2_000, request_timeout: 4_000]

  def publish(%{"id" => id} = event) do
    with {:ok, offset} <- publish_to(@topic, @partition, id, Jason.encode!(event)),
         do: {:ok, %{id: id, partition: @partition, offset: offset}}
  end

  defdelegate publish_to(topic, partition, key, body), to: Client

  def status do
    with {:ok, log_end} <-
           :brod.resolve_offset(@endpoints, @topic, @partition, :latest, @connection),
         {:ok, next} <- committed() do
      {:ok, %{log_end: log_end, next: next}}
    end
  end

  def replay(offset) when is_integer(offset) and offset >= 0 do
    with {:ok, {_end, records}} <-
           :brod.fetch({@endpoints, @connection}, @topic, @partition, offset, %{
             max_wait_time: 500,
             min_bytes: 1,
             max_bytes: 16_384
           }),
         [record | _] <- records,
         {:ok, %{offset: ^offset} = receipt} <- KafkaConsumer.decode(record, @partition) do
      {:ok, receipt}
    else
      {:error, _} = error -> error
      _ -> {:error, :offset_missing}
    end
  end

  def consume(mode) when mode in [:finish, :interrupt] do
    case :global.trans({{__MODULE__, :reader}, self()}, fn -> read_one(mode) end, [node()], 0) do
      :aborted -> {:error, :consumer_busy}
      result -> result
    end
  end

  defp read_one(mode) do
    ref = make_ref()

    config = %{
      client: @client,
      group_id: @group,
      topics: [@topic],
      cb_module: KafkaConsumer,
      init_data: %{owner: self(), ref: ref, mode: mode},
      message_type: :message,
      consumer_config: [offset_reset_policy: :reset_to_earliest],
      group_config: [offset_commit_policy: :commit_to_kafka_v2, offset_commit_interval_seconds: 1]
    }

    with :ok <- client(), {:ok, pid} <- :brod.start_link_group_subscriber_v2(config) do
      try do
        receive do
          {^ref, {:ok, %{offset: offset} = receipt}} when mode == :finish ->
            with :ok <- await_commit(offset + 1, System.monotonic_time(:millisecond) + 5_000) do
              {:ok, receipt}
            end

          {^ref, result} ->
            result
        after
          6_000 -> {:error, :no_delivery}
        end
      after
        :brod_group_subscriber_v2.stop(pid)
      end
    end
  end

  defp client, do: :brod.start_client(@endpoints, @client, @connection)

  defp committed(attempts \\ 3) do
    case :brod.fetch_committed_offsets(@endpoints, @connection, @group) do
      {:ok, topics} ->
        partition =
          for %{name: @topic, partitions: list} <- topics,
              %{partition_index: @partition} = entry <- list,
              do: entry

        read_offset(List.first(partition))

      {:error, [error_code: :coordinator_not_available, error_msg: _]} when attempts > 0 ->
        Process.sleep(300)
        committed(attempts - 1)

      {:error, _} = error ->
        error
    end
  end

  defp read_offset(nil), do: {:ok, nil}
  defp read_offset(%{error_code: :no_error, committed_offset: -1}), do: {:ok, nil}
  defp read_offset(%{error_code: :no_error, committed_offset: n}), do: {:ok, n}
  defp read_offset(%{error_code: reason}), do: {:error, reason}

  defp await_commit(expected, deadline) do
    with {:ok, next} <- committed() do
      cond do
        is_integer(next) and next >= expected ->
          :ok

        System.monotonic_time(:millisecond) >= deadline ->
          {:error, :commit_unknown}

        true ->
          Process.sleep(120)
          await_commit(expected, deadline)
      end
    end
  end
end
