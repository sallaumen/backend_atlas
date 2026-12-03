defmodule BackendAtlas.Ingestion.RabbitMQ.Publisher do
  @moduledoc "Declares the reservation topology and publishes with routing checks and broker confirms."
  alias AMQP.{Exchange, Queue}
  alias BackendAtlas.Ingestion.RabbitMQ.Client

  @exchange "atlas.reservas"
  @queue "atlas.reservas.v1"
  @dlq "atlas.reservas.erros"
  def queue, do: @queue

  def setup do
    Client.with_channel(fn ch ->
      args = [
        {"x-queue-type", :longstr, "quorum"},
        {"x-overflow", :longstr, "reject-publish"},
        {"x-dead-letter-strategy", :longstr, "at-least-once"},
        {"x-dead-letter-exchange", :longstr, ""},
        {"x-dead-letter-routing-key", :longstr, @dlq}
      ]

      with :ok <- Exchange.direct(ch, @exchange, durable: true),
           {:ok, _} <-
             Queue.declare(ch, @dlq,
               durable: true,
               arguments: [{"x-queue-type", :longstr, "quorum"}]
             ),
           {:ok, _} <- Queue.declare(ch, @queue, durable: true, arguments: args),
           do: Queue.bind(ch, @queue, @exchange, routing_key: "reserva.criada")
    end)
  end

  def publish(entries) do
    Client.with_channel(&publish_on_channel(&1, entries))
  end

  defp publish_on_channel(ch, entries) do
    with :ok <- Client.confirms(ch) do
      Enum.reduce_while(entries, {:ok, 0}, &publish_entry(ch, &1, &2))
    end
  end

  defp publish_entry(ch, {id, _order, raw}, {:ok, count}) do
    case Client.publish_confirmed(ch, @exchange, "reserva.criada", id, raw) do
      :ok -> {:cont, {:ok, count + 1}}
      {:error, reason} -> {:halt, {:error, %{confirmed: count, reason: reason}}}
    end
  end
end
