defmodule BackendAtlas.Ingestion.Kafka.Acknowledger do
  @moduledoc """
  BroadwayKafka acknowledges both successful and failed messages. Forward only
  offsets with a durable outcome so the connector cannot commit past a gap.
  """
  @behaviour Broadway.Acknowledger
  require Logger

  def wrap(%{acknowledger: {__MODULE__, _, _}} = message), do: message

  def wrap(%{acknowledger: {module, ref, data}} = message),
    do: %{message | acknowledger: {__MODULE__, {module, ref}, data}}

  @impl true
  def ack({module, ref}, successful, failed) do
    ok = durable(successful, module, ref)
    errors = durable(failed, module, ref)
    missing = length(successful) + length(failed) - length(ok) - length(errors)
    if missing > 0, do: Logger.error("ingestion.offset_held", source: :kafka, batch_size: missing)
    if ok != [] or errors != [], do: module.ack(ref, ok, errors)
    :ok
  end

  defp durable(messages, module, ref) do
    for %{metadata: %{persisted: true}, acknowledger: {__MODULE__, _, data}} = m <- messages,
        do: %{m | acknowledger: {module, ref, data}}
  end
end
