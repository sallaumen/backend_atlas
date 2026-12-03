defmodule BackendAtlas.Ingestion.Processor do
  @moduledoc """
  Processes input data. The decoder interprets each body, and the writer returns
  one outcome per entry, in input order, after the transaction commits.
  Both steps can be called directly with plain Elixir data.
  """
  require Logger

  @type payload :: binary() | nil | :undefined
  @type decision :: {:valid, term()} | {:invalid, atom()}
  @type outcome :: :applied | :duplicate | {:rejected, atom()}
  @type entry :: %{
          required(:body) => binary(),
          required(:decision) => decision(),
          required(:key) => String.t(),
          optional(:metadata) => map()
        }

  @type context :: %{
          required(:source) => atom(),
          required(:trigger) => atom(),
          optional(atom()) => term()
        }
  @type writer :: ([entry()], context() -> {[outcome()], map()})

  @doc "Passes the original payload to the decoder, including missing values, and returns a binary for storage."
  @spec prepare(payload(), (payload() -> decision())) :: {binary(), decision()}
  def prepare(payload, decode) do
    body = if payload in [nil, :undefined], do: <<>>, else: payload
    {body, decode.(payload)}
  end

  @doc "Commits a batch for one source, emits its receipt, and returns the durable outcomes in order."
  @spec process_batch!([entry()], context(), writer()) :: [outcome()]
  def process_batch!([], _context, _persist), do: []

  def process_batch!(entries, context, persist) do
    started = System.monotonic_time(:millisecond)
    {outcomes, stats} = persist.(entries, context)

    if length(outcomes) != length(entries) do
      raise ArgumentError, "a batch must return one persisted outcome per delivery"
    end

    measures = Map.put(stats, :duration_ms, System.monotonic_time(:millisecond) - started)
    :telemetry.execute([:backend_atlas, :ingestion, :batch], measures, context)
    Logger.info("ingestion.batch_committed", Map.to_list(Map.merge(measures, context)))

    for {entry, {:rejected, reason}} <- Enum.zip(entries, outcomes) do
      metadata = Map.merge(context, Map.get(entry, :metadata, %{}))

      Logger.warning(
        "ingestion.quarantined",
        [reason: reason, delivery_key: entry.key] ++ Map.to_list(metadata)
      )
    end

    outcomes
  end
end
