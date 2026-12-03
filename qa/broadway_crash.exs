# Subprocesso descartável iniciado pelo ensaio qa/broadway.exs.
defmodule BackendAtlas.Ingestion.CrashProbe do
  alias BackendAtlas.Ingestion.{Kafka, RabbitMQ, Sample}

  def run do
    id = System.fetch_env!("ATLAS_QA_CRASH_ORDER")
    :ok = :telemetry.attach(id, [:backend_atlas, :ingestion, :batch], &__MODULE__.hold/4, self())
    event = Sample.envelope(id, "pedido-" <> id, 1)

    for publisher <- [RabbitMQ.Publisher, Kafka.Publisher],
        do: {:ok, 1} = publisher.publish([event])

    for source <- [:rabbit, :kafka] do
      receive do
        {:committed, ^source} -> :ok
      after
        65_000 -> raise "faltou commit de #{source}"
      end
    end

    System.halt(86)
  end

  def hold(_, %{applied: 1}, %{source: source}, owner) do
    send(owner, {:committed, source})
    Process.sleep(:infinity)
  end

  def hold(_, _, _, _), do: :ok
end

BackendAtlas.Ingestion.CrashProbe.run()
