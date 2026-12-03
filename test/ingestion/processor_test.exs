defmodule BackendAtlas.Ingestion.ProcessorTest do
  use ExUnit.Case, async: true
  import ExUnit.CaptureLog

  alias BackendAtlas.Ingestion.Processor

  test "a plain decoder sees the original value, including a missing payload" do
    assert {"42", {:valid, 42}} =
             Processor.prepare("42", fn raw -> {:valid, String.to_integer(raw)} end)

    assert {"", {:invalid, :missing}} =
             Processor.prepare(:undefined, fn :undefined -> {:invalid, :missing} end)
  end

  test "the batch receipt follows persistence and decisions keep their positions" do
    handler = make_ref()
    event = [:backend_atlas, :ingestion, :batch]
    :ok = :telemetry.attach(handler, event, &__MODULE__.observe/4, self())
    on_exit(fn -> :telemetry.detach(handler) end)
    records = [entry("a"), entry("b"), entry("c")]
    outcomes = [:applied, {:rejected, :invalid_value}, :duplicate]

    context = %{source: :example, trigger: :size, page: 2}

    writer = fn ^records, ^context ->
      send(self(), :committed)
      {outcomes, %{batch_size: 3, applied: 1, rejected: 1, duplicates: 1}}
    end

    log =
      capture_log(fn ->
        assert ^outcomes = Processor.process_batch!(records, context, writer)
      end)

    assert log =~ "ingestion.quarantined"
    assert log =~ "delivery_key=b"
    assert_receive first
    assert first == :committed
    assert_receive {:batch, %{batch_size: 3}, %{source: :example, page: 2, trigger: :size}}
  end

  test "plain deliveries can omit diagnostic metadata" do
    records = [%{key: "file-1", body: "42", decision: {:valid, 42}}]
    context = %{source: :file, trigger: :size}
    writer = fn ^records, ^context -> {[:applied], %{batch_size: 1}} end
    assert [:applied] == Processor.process_batch!(records, context, writer)
  end

  test "an incomplete result cannot settle an entire batch" do
    assert_raise ArgumentError, ~r/one persisted outcome per delivery/, fn ->
      Processor.process_batch!(
        [entry("a"), entry("b")],
        %{source: :example, trigger: :size},
        fn _, _ ->
          {[:applied], %{applied: 1}}
        end
      )
    end
  end

  def observe(_, measures, %{source: :example} = meta, pid),
    do: send(pid, {:batch, measures, meta})

  def observe(_, _, _, _), do: :ok

  defp entry(key), do: %{body: key, decision: {:valid, key}, key: key, metadata: %{page: 2}}
end
