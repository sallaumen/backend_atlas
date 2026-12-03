defmodule BackendAtlas.Ingestion.Retry do
  @moduledoc """
  Keeps the batch in flight while storage is unavailable. Persistent operational
  errors, such as an invalid schema, are logged and require intervention.
  """
  require Logger

  @transient [
    :deadlock_detected,
    :serialization_failure,
    :lock_not_available,
    :query_canceled,
    :admin_shutdown,
    :cannot_connect_now,
    :too_many_connections
  ]

  def transaction(fun, source, attempt \\ 1) do
    case execute(fun) do
      {:ok, result} ->
        result

      {:retry, level, reason} ->
        ceiling = min(5_000, 100 * Integer.pow(2, min(attempt - 1, 6)))
        delay = div(ceiling, 2) + :rand.uniform(div(ceiling, 2))
        metadata = %{source: source, reason: reason, attempt: attempt}
        :telemetry.execute([:backend_atlas, :ingestion, :retry], %{wait_ms: delay}, metadata)

        if attempt == 1 or rem(attempt, 10) == 0 do
          Logger.log(
            level,
            "ingestion.storage_retry",
            Map.to_list(Map.put(metadata, :wait_ms, delay))
          )
        end

        Process.sleep(delay)
        transaction(fun, source, attempt + 1)
    end
  end

  defp execute(fun) do
    {:ok, fun.()}
  rescue
    error in DBConnection.ConnectionError ->
      {:retry, :warning, error.reason}

    error in Postgrex.Error ->
      reason = error.postgres && error.postgres.code
      level = if reason in @transient, do: :warning, else: :error
      {:retry, level, reason || :postgres_error}
  catch
    :exit, {:noproc, _} -> {:retry, :warning, :pool_unavailable}
    :exit, {:shutdown, _} -> {:retry, :warning, :pool_shutdown}
  end
end
