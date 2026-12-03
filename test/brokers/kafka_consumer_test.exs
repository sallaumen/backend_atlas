defmodule BackendAtlas.Brokers.KafkaConsumerTest do
  use ExUnit.Case, async: true
  alias BackendAtlas.Brokers.KafkaConsumer
  require KafkaConsumer

  test "a tombstone reports an invalid delivery and leaves the manual group's offset uncommitted" do
    ref = make_ref()
    state = %{owner: self(), ref: ref, mode: :finish, partition: 0}

    for value <- [nil, :undefined] do
      message = KafkaConsumer.message(offset: 2, value: value)
      assert {:ok, :done} = KafkaConsumer.handle_message(message, state)
      assert_received {^ref, {:error, :invalid_payload}}
    end
  end
end
