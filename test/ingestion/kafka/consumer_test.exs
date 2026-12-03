defmodule BackendAtlas.Ingestion.Kafka.ConsumerTest do
  use ExUnit.Case, async: true
  alias BackendAtlas.Ingestion.Kafka.Consumer
  alias Broadway.Message

  test "only durable rejections reach the connector when a callback crashes" do
    key = {1, "reservations", 2}
    ref = {self(), key}

    durable = %Message{
      data: <<>>,
      metadata: %{persisted: true},
      status: {:failed, :invalid_json},
      acknowledger: {BroadwayKafka.Acknowledger, ref, %{offset: 6}}
    }

    # A processor or batch callback can fail after validation but before commit.
    pending = %{
      durable
      | acknowledger: {BroadwayKafka.Acknowledger, ref, %{offset: 7}},
        metadata: %{decision: {:valid, %{id: "one"}}},
        status: {:error, RuntimeError.exception("batch crashed"), []}
    }

    prepared = Consumer.prepare_messages([durable, pending], nil)
    assert Consumer.handle_failed(prepared, nil) == prepared
    Broadway.Acknowledger.ack_messages([], prepared)
    assert_received {:ack, ^key, [6]}

    # Broadway can also return an original delivery if preparation itself failed.
    [failed] = Consumer.handle_failed([pending], nil)
    Broadway.Acknowledger.ack_messages([], [failed])
    refute_received {:ack, _, _}
  end

  test "topic, partition and offset identify a physical record" do
    assert "t/0/9" == Consumer.delivery_key(%{topic: "t", partition: 0, offset: 9})
  end

  test "tombstones are prepared as missing payloads" do
    for value <- [nil, :undefined] do
      message = %Message{data: value, acknowledger: {Broadway.NoopAcknowledger, nil, nil}}

      assert %{data: "", metadata: %{decision: {:invalid, :missing_payload}}} =
               Consumer.handle_message(:default, message, nil)
    end
  end
end
