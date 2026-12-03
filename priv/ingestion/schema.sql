BEGIN;
CREATE TABLE IF NOT EXISTS atlas_reservations (
  source text NOT NULL,
  event_id text NOT NULL,
  order_ref text NOT NULL,
  units integer NOT NULL CHECK (units BETWEEN 1 AND 100),
  created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (source, event_id)
);
-- Earlier installations restricted the source to a fixed list.
ALTER TABLE atlas_reservations DROP CONSTRAINT IF EXISTS atlas_reservations_source_check;
CREATE TABLE IF NOT EXISTS atlas_quarantine (
  source text NOT NULL,
  delivery_key text NOT NULL,
  reason text NOT NULL,
  payload bytea NOT NULL,
  payload_bytes integer NOT NULL,
  sha256 text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (source, delivery_key, reason)
);
CREATE TABLE IF NOT EXISTS atlas_batches (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  source text NOT NULL,
  trigger text NOT NULL,
  metadata jsonb NOT NULL DEFAULT '{}',
  size integer NOT NULL,
  applied integer NOT NULL,
  duplicates integer NOT NULL,
  rejected integer NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  CHECK (size = applied + duplicates + rejected)
);
-- Backfill legacy receipts once when upgrading from the partition_id schema.
DO $migration$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = current_schema() AND table_name = 'atlas_batches' AND column_name = 'metadata'
  ) THEN
    ALTER TABLE atlas_batches ADD COLUMN metadata jsonb NOT NULL DEFAULT '{}';
    UPDATE atlas_batches SET metadata = jsonb_build_object('partition', partition_id)
    WHERE partition_id IS NOT NULL;
  END IF;
END
$migration$;
CREATE INDEX IF NOT EXISTS atlas_reservations_order ON atlas_reservations(order_ref, source);
CREATE INDEX IF NOT EXISTS atlas_quarantine_recent ON atlas_quarantine(created_at DESC);
COMMIT;
