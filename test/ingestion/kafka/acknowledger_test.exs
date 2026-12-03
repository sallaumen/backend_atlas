defmodule BackendAtlas.Ingestion.Kafka.AcknowledgerTest do
  use ExUnit.Case, async: true
  alias BackendAtlas.Ingestion.Kafka.Acknowledger, as: KafkaAck
  alias BroadwayKafka.Acknowledger

  test "an unpersisted failure blocks offsets past the gap, across multiple batches" do
    ref = {self(), {1, "reservas", 2}}
    {_, key} = ref

    messages =
      for offset <- [6, 7, 8] do
        msg = %Broadway.Message{data: "{}", acknowledger: {Acknowledger, ref, %{offset: offset}}}
        msg = KafkaAck.wrap(msg)
        %{msg | metadata: %{persisted: offset != 7}}
      end

    [ok, pending, parked] = messages
    assert :ok = KafkaAck.ack({Acknowledger, ref}, [ok], [pending, parked])
    assert_received {:ack, ^key, [6, 8]}

    tracker =
      Acknowledger.new()
      |> Acknowledger.add([{1, "reservas", 2, 6}])
      |> Acknowledger.update_last_offset(key, 9, [6, 7, 8])

    assert {false, 6, tracker} = Acknowledger.update_current_offset(tracker, key, [6, 8])
    assert :ok = KafkaAck.ack({Acknowledger, ref}, [], [pending])
    refute_received {:ack, _, _}
    assert {true, 8, _} = Acknowledger.update_current_offset(tracker, key, [7])
  end
end
