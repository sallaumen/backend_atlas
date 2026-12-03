defmodule BackendAtlas.Ingestion.Store do
  @moduledoc """
  The reservation is the idempotent business effect, keyed by (source, event_id).
  One transaction writes reservations, quarantined deliveries, and a batch receipt.
  The caller receives outcomes only after commit.
  """
  alias BackendAtlas.Ingestion.{Reservation, Retry}

  def persist!(entries, %{source: source, trigger: trigger} = context) do
    Retry.transaction(
      fn ->
        {:ok, result} =
          Postgrex.transaction(__MODULE__, fn conn ->
            Postgrex.query!(conn, "SET LOCAL lock_timeout = '500ms'", [])

            write(
              conn,
              to_string(source),
              entries,
              to_string(trigger),
              Map.drop(context, [:source, :trigger])
            )
          end)

        result
      end,
      source
    )
  end

  defp write(conn, source, entries, trigger, metadata) do
    valid = for %{decision: {:valid, event}} <- entries, do: event
    {inserted, stored} = reserve(conn, source, valid)
    {outcomes, _} = Enum.map_reduce(entries, inserted, &classify(&1, &2, stored))
    errors = for {entry, {:rejected, why}} <- Enum.zip(entries, outcomes), do: {entry, why}
    park(conn, source, errors)

    counts =
      Enum.frequencies_by(outcomes, fn
        {:rejected, _} -> :rejected
        disposition -> disposition
      end)

    stats = %{
      applied: counts[:applied] || 0,
      duplicates: counts[:duplicate] || 0,
      rejected: length(errors),
      batch_size: length(entries)
    }

    Postgrex.query!(
      conn,
      """
      INSERT INTO atlas_batches(source,trigger,metadata,size,applied,duplicates,rejected)
      VALUES ($1,$2,$3,$4,$5,$6,$7)
      """,
      [
        source,
        trigger,
        metadata,
        stats.batch_size,
        stats.applied,
        stats.duplicates,
        stats.rejected
      ]
    )

    {outcomes, stats}
  end

  defp reserve(_conn, _source, []), do: {MapSet.new(), %{}}

  defp reserve(conn, source, valid) do
    # Acquire keys in a stable order. The first occurrence of an ID in the batch takes precedence.
    unique = valid |> Enum.uniq_by(& &1.id) |> Enum.sort_by(& &1.id)
    ids = Enum.map(unique, & &1.id)

    inserted =
      Postgrex.query!(
        conn,
        """
        INSERT INTO atlas_reservations (source, event_id, order_ref, units)
        SELECT $1, * FROM unnest($2::text[], $3::text[], $4::integer[]) AS r(id, pedido, units)
        ORDER BY id ON CONFLICT (source, event_id) DO NOTHING RETURNING event_id
        """,
        [source, ids, Enum.map(unique, & &1.order), Enum.map(unique, & &1.units)]
      )

    stored =
      Postgrex.query!(
        conn,
        """
        SELECT event_id, order_ref, units FROM atlas_reservations WHERE source = $1 AND event_id = ANY($2)
        """,
        [source, ids]
      )

    {MapSet.new(inserted.rows, fn [id] -> id end),
     Map.new(stored.rows, fn [id, order, n] -> {id, {order, n}} end)}
  end

  defp classify(%{decision: {:invalid, reason}}, inserted, _stored),
    do: {{:rejected, reason}, inserted}

  defp classify(%{decision: {:valid, e}}, inserted, stored) do
    cond do
      Map.fetch!(stored, e.id) != {e.order, e.units} ->
        {{:rejected, :event_id_conflict}, inserted}

      MapSet.member?(inserted, e.id) ->
        {:applied, MapSet.delete(inserted, e.id)}

      true ->
        {:duplicate, inserted}
    end
  end

  defp park(_conn, _source, []), do: :ok

  defp park(conn, source, errors) do
    rows = Enum.sort_by(errors, fn {entry, why} -> {entry.key, why} end)

    Postgrex.query!(
      conn,
      """
      INSERT INTO atlas_quarantine (source, delivery_key, reason, payload, payload_bytes, sha256)
      SELECT $1, * FROM unnest($2::text[], $3::text[], $4::bytea[], $5::integer[], $6::text[])
      ON CONFLICT (source,delivery_key,reason) DO NOTHING
      """,
      [
        source,
        Enum.map(rows, fn {e, _} -> e.key end),
        Enum.map(rows, fn {_, why} -> to_string(why) end),
        Enum.map(rows, fn {e, _} -> Reservation.preview(e.body) end),
        Enum.map(rows, fn {e, _} -> byte_size(e.body) end),
        Enum.map(rows, fn {e, _} -> Reservation.digest(e.body) end)
      ]
    )
  end

  def dashboard(order, source) do
    source = to_string(source)

    with {:ok, effects} <-
           Postgrex.query(
             __MODULE__,
             "SELECT count(*), COALESCE(sum(units),0)::bigint FROM atlas_reservations WHERE order_ref=$1 AND source=$2",
             [order, source]
           ),
         {:ok, batches} <-
           Postgrex.query(
             __MODULE__,
             "SELECT id, trigger, metadata, size, applied, duplicates, rejected FROM atlas_batches WHERE source=$1 ORDER BY id DESC LIMIT 12",
             [source]
           ),
         {:ok, errors} <-
           Postgrex.query(
             __MODULE__,
             "SELECT reason, delivery_key FROM atlas_quarantine WHERE source=$1 ORDER BY created_at DESC LIMIT 6",
             [source]
           ) do
      [[count, units]] = effects.rows
      {:ok, %{effects: {count, units}, batches: batches.rows, errors: errors.rows}}
    end
  end
end
