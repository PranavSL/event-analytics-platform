-- Databases that had tables before Flyway was introduced were baselined at V1, so V1 never ran there.
-- This gives an older wiki_events the same columns and indexes as V1. Everywhere else it changes nothing.
-- It fails on purpose if wiki_events itself is missing.

-- Only when needed: applied to a TIMESTAMPTZ column, AT TIME ZONE would shift the values.
DO $$
BEGIN
    IF EXISTS (SELECT FROM information_schema.columns
               WHERE table_schema = current_schema()
                 AND table_name = 'wiki_events'
                 AND column_name = 'event_time'
                 AND data_type = 'timestamp without time zone') THEN
        ALTER TABLE wiki_events
            ALTER COLUMN event_time TYPE TIMESTAMPTZ USING event_time AT TIME ZONE 'UTC';
    END IF;
END $$;

ALTER TABLE wiki_events
    ALTER COLUMN wiki       TYPE TEXT,
    ALTER COLUMN event_type TYPE TEXT,
    ALTER COLUMN username   TYPE TEXT,
    -- The real ingestion time of older rows is unknown; they get the time of this migration.
    ADD COLUMN IF NOT EXISTS ingested_at TIMESTAMPTZ NOT NULL DEFAULT now();

CREATE INDEX IF NOT EXISTS idx_events_time      ON wiki_events (event_time);
CREATE INDEX IF NOT EXISTS idx_events_wiki_time ON wiki_events (wiki, event_time);
