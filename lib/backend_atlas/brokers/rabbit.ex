defmodule BackendAtlas.Brokers.Rabbit do
  @moduledoc "Manual AMQP 0-9-1 lab. Each action opens a channel, performs one step, and closes the connection."
  alias AMQP.{Basic, Exchange, Queue}
  alias BackendAtlas.Brokers.Order
  alias BackendAtlas.Ingestion.RabbitMQ.Client

  @exchange "atlas.eventos"
  @queue "atlas.pedidos"
  @key "pedido.criado"

  def setup do
    with_channel(fn channel ->
      with :ok <- Exchange.direct(channel, @exchange, durable: true),
           {:ok, _} <- Queue.declare(channel, @queue, durable: true) do
        Queue.bind(channel, @queue, @exchange, routing_key: @key)
      end
    end)
  end

  def status do
    with_channel(fn channel ->
      with {:ok, queue} <- Queue.declare(channel, @queue, passive: true),
           do: {:ok, queue.message_count}
    end)
  end

  def publish(%{"id" => id} = event) do
    with_channel(fn channel ->
      with :ok <- confirms(channel),
           :ok <- publish_confirmed(channel, @exchange, @key, id, Jason.encode!(event)) do
        {:ok, %{id: id}}
      end
    end)
  end

  defdelegate confirms(channel), to: Client
  defdelegate publish_confirmed(channel, exchange, key, id, body), to: Client

  def consume(mode) when mode in [:finish, :interrupt], do: consume(fn _ -> mode end)

  def consume(decision) when is_function(decision, 1) do
    with_channel(fn channel ->
      with :ok <- Basic.qos(channel, prefetch_count: 1),
           {:ok, tag} <- Basic.consume(channel, @queue, self(), no_ack: false) do
        receive do
          {:basic_deliver, body, %{consumer_tag: ^tag} = meta} ->
            delivered(channel, tag, body, meta, decision)

          {:basic_cancel, %{consumer_tag: ^tag}} ->
            {:error, :consumer_cancelled}
        after
          2_000 -> {:error, :no_delivery}
        end
      end
    end)
  end

  defp delivered(channel, tag, body, meta, decision) do
    # The unacknowledged delivery belongs to this channel even after the subscription is cancelled.
    with {:ok, ^tag} <- Basic.cancel(channel, tag),
         {:ok, order} <- Order.receipt(body) do
      receipt = Map.merge(order, %{redelivered: meta.redelivered, tag: meta.delivery_tag})
      mode = decision.(receipt)

      with :ok <- settle(channel, meta.delivery_tag, mode),
           do: {:ok, Map.put(receipt, :mode, mode)}
    end
  end

  defp settle(channel, delivery_tag, :finish), do: Basic.ack(channel, delivery_tag)
  defp settle(_channel, _tag, :interrupt), do: :ok

  defdelegate connection_options(), to: Client
  defdelegate with_channel(fun), to: Client
end
