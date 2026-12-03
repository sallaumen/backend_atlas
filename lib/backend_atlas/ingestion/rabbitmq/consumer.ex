defmodule BackendAtlas.Ingestion.RabbitMQ.Consumer do
  @moduledoc "Consumes reservations continuously and settles each delivery after its SQL transaction."
  use Broadway
  alias BackendAtlas.Ingestion.{Processor, Reservation, Store}
  alias BackendAtlas.Ingestion.RabbitMQ.{Client, Publisher}
  alias Broadway.Message

  def start_link(_opts) do
    Broadway.start_link(__MODULE__,
      name: __MODULE__,
      producer: [
        module:
          {BroadwayRabbitMQ.Producer,
           [
             queue: Publisher.queue(),
             connection: Client.connection_options(),
             qos: [prefetch_count: 24],
             metadata: [:message_id, :redelivered],
             on_success: :ack,
             # A callback crash leaves its original deliveries eligible for redelivery.
             on_failure: :reject_and_requeue,
             backoff_type: :rand_exp
           ]},
        concurrency: 1
      ],
      processors: [default: [concurrency: 3, min_demand: 2, max_demand: 8]],
      batchers: [default: [concurrency: 2, batch_size: 5, batch_timeout: 750]],
      shutdown: 15_000
    )
  end

  @impl true
  def handle_message(:default, message, _context) do
    {body, decision} = Processor.prepare(message.data, &Reservation.decode/1)
    %{message | data: body, metadata: Map.put(message.metadata, :decision, decision)}
  end

  @impl true
  def handle_batch(:default, messages, %{trigger: trigger}, _context),
    do: commit_batch(messages, trigger)

  defp commit_batch(messages, trigger) do
    entries = Enum.map(messages, &delivery/1)

    outcomes =
      Processor.process_batch!(entries, %{source: :rabbit, trigger: trigger}, &Store.persist!/2)

    Enum.zip_with(messages, outcomes, &settle/2)
  end

  defp delivery(%Message{data: body, metadata: meta}) do
    %{body: body, decision: meta.decision, key: delivery_key(meta[:message_id], body)}
  end

  # A redelivery on a new channel has a new delivery tag.
  def delivery_key(id, body) do
    prefix =
      if is_binary(id) and byte_size(id) in 1..96 and
           Regex.match?(~r/\A[A-Za-z0-9][A-Za-z0-9_.:-]{0,95}\z/, id), do: id, else: "sem-id"

    prefix <> "/" <> Reservation.digest(body)
  end

  defp settle(message, outcome) do
    durable = %{message | metadata: Map.put(message.metadata, :persisted, true)}

    case outcome do
      {:rejected, reason} ->
        durable |> Message.configure_ack(on_failure: :reject) |> Message.failed(reason)

      result when result in [:applied, :duplicate] ->
        durable
    end
  end
end
