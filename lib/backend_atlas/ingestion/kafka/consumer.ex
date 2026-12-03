defmodule BackendAtlas.Ingestion.Kafka.Consumer do
  @moduledoc "Consumes reservation events continuously and commits durable offsets per partition."
  use Broadway
  alias BackendAtlas.Ingestion.Kafka.{Acknowledger, Publisher}
  alias BackendAtlas.Ingestion.{Processor, Reservation, Store}
  alias Broadway.Message
  @group "atlas-reservas-v1"
  def group, do: @group

  def start_link(_opts) do
    Broadway.start_link(__MODULE__,
      name: __MODULE__,
      producer: [
        module:
          {BroadwayKafka.Producer,
           [
             hosts: [{"127.0.0.1", 9092}],
             topics: [Publisher.topic()],
             group_id: @group,
             offset_reset_policy: :earliest,
             begin_offset: :assigned,
             offset_commit_on_ack: true,
             receive_interval: 100
           ]},
        concurrency: 1
      ],
      processors: [default: [concurrency: 3, min_demand: 2, max_demand: 8]],
      batchers: [default: [concurrency: 2, batch_size: 5, batch_timeout: 750]],
      shutdown: 15_000
    )
  end

  @impl true
  def prepare_messages(messages, _context), do: Enum.map(messages, &Acknowledger.wrap/1)
  @impl true
  def handle_message(:default, message, _context) do
    {body, decision} = Processor.prepare(message.data, &Reservation.decode/1)
    %{message | data: body, metadata: Map.put(message.metadata, :decision, decision)}
  end

  @impl true
  def handle_batch(:default, messages, %{trigger: trigger}, _context),
    do: commit_batch(messages, trigger)

  # Broadway returns the original deliveries if a callback raises, including
  # failures in prepare_messages/2 before the custom acknowledger was installed.
  @impl true
  def handle_failed(messages, _context), do: Enum.map(messages, &Acknowledger.wrap/1)

  defp commit_batch([first | _] = messages, trigger) do
    context = %{source: :kafka, trigger: trigger, partition: first.metadata.partition}
    entries = Enum.map(messages, &delivery/1)
    outcomes = Processor.process_batch!(entries, context, &Store.persist!/2)
    Enum.zip_with(messages, outcomes, &settle/2)
  end

  defp delivery(%Message{data: body, metadata: meta}) do
    %{
      body: body,
      decision: meta.decision,
      key: delivery_key(meta),
      metadata: Map.take(meta, [:partition, :offset])
    }
  end

  def delivery_key(%{topic: topic, partition: part, offset: offset}),
    do: "#{topic}/#{part}/#{offset}"

  defp settle(message, outcome) do
    durable = %{message | metadata: Map.put(message.metadata, :persisted, true)}

    case outcome do
      {:rejected, reason} -> Message.failed(durable, reason)
      result when result in [:applied, :duplicate] -> durable
    end
  end
end
