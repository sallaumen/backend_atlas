defmodule BackendAtlas.Ingestion.RabbitMQ.Client do
  @moduledoc "Opens an AMQP channel and matches each confirmation to its in-flight publication."
  alias AMQP.{Basic, Channel, Confirm, Connection}

  def connection_options do
    [
      host: "127.0.0.1",
      port: 5672,
      virtual_host: "atlas",
      username: "atlas",
      password: System.get_env("ATLAS_RABBIT_PASSWORD", "atlas-local"),
      connection_timeout: 2_000
    ]
  end

  def with_channel(fun) do
    with {:ok, conn} <- Connection.open(connection_options(), "Backend Atlas") do
      try do
        with {:ok, channel} <- Channel.open(conn), do: fun.(channel)
      after
        Connection.close(conn)
      end
    end
  end

  def confirms(channel) do
    with :ok <- Confirm.select(channel),
         :ok <- Basic.return(channel, self()),
         do: Confirm.register_handler(channel, self())
  end

  # One publication is in flight per channel. The same process receives returns and confirms.
  def publish_confirmed(channel, exchange, key, id, body) do
    seq = Confirm.next_publish_seqno(channel)

    with :ok <-
           Basic.publish(channel, exchange, key, body,
             message_id: id,
             content_type: "application/json",
             persistent: true,
             mandatory: true
           ),
         do: await_confirm(id, seq, :routed)
  end

  defp await_confirm(id, seq, routing) do
    receive do
      {:basic_return, _, %{message_id: ^id}} -> await_confirm(id, seq, :unroutable)
      {:basic_ack, ^seq, _} when routing == :routed -> :ok
      {:basic_ack, ^seq, _} -> {:error, :unroutable}
      {:basic_nack, ^seq, _} -> {:error, :publisher_nack}
    after
      4_000 -> {:error, :confirm_unknown}
    end
  end
end
