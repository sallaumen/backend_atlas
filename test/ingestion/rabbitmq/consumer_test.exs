defmodule BackendAtlas.Ingestion.RabbitMQ.ConsumerTest do
  use ExUnit.Case, async: true
  alias BackendAtlas.Ingestion.RabbitMQ.Consumer
  alias Broadway.Message

  def reject(pid, tag, options) do
    send(pid, {:rejected, tag, options})
    :ok
  end

  test "a callback crash requeues the original delivery while a durable rejection goes to the DLQ" do
    data = %{
      on_failure: :reject_and_requeue,
      delivery_tag: 1,
      client: __MODULE__,
      redelivered: false
    }

    pending = %Message{
      data: "valid body",
      metadata: %{decision: {:valid, %{id: "one"}}},
      status: {:error, RuntimeError.exception("batch crashed"), []},
      acknowledger: {BroadwayRabbitMQ.Producer, self(), data}
    }

    durable = %{
      pending
      | acknowledger: {BroadwayRabbitMQ.Producer, self(), %{data | delivery_tag: 2}},
        status: {:failed, :invalid_units},
        metadata: %{persisted: true}
    }

    durable = Message.configure_ack(durable, on_failure: :reject)
    failed = Broadway.Acknowledger.maybe_handle_failed_messages([pending, durable], Consumer, nil)
    Broadway.Acknowledger.ack_messages([], failed)
    assert_received {:rejected, 1, [requeue: true]}
    assert_received {:rejected, 2, [requeue: false]}
  end

  test "redelivery tags do not change the durable delivery key" do
    key = Consumer.delivery_key("m", "raw")
    assert key == Consumer.delivery_key("m", "raw")
    refute key == Consumer.delivery_key("m", "changed")
    assert Consumer.delivery_key(nil, "raw") =~ "sem-id/"
  end
end
