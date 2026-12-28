-- Tables for Earthquake Analyser Live.
-- Postgres runs this file once, the first time the data volume is created.
-- (To run it again you have to delete the volume: docker compose down -v)

-- One row per batch of raw data that the ingestor saved in staging.
CREATE TABLE batches (
    batch_id       TEXT PRIMARY KEY,
    source         TEXT NOT NULL,
    raw_path       TEXT NOT NULL,
    status         TEXT NOT NULL DEFAULT 'pending'
                   CHECK (status IN ('pending', 'processing', 'done', 'failed')),
    attempts       INTEGER NOT NULL DEFAULT 0,
    rows_rejected  INTEGER NOT NULL DEFAULT 0,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The cleaned earthquakes. (source, event_id) is the key that makes it safe
-- to process the same batch twice.
CREATE TABLE quakes (
    source         TEXT NOT NULL,
    event_id       TEXT NOT NULL,
    event_time     TIMESTAMPTZ NOT NULL,
    magnitude      DOUBLE PRECISION NOT NULL,
    depth_km       DOUBLE PRECISION,
    depth_class    TEXT,
    place          TEXT,
    lat            DOUBLE PRECISION NOT NULL CHECK (lat BETWEEN -90 AND 90),
    lon            DOUBLE PRECISION NOT NULL CHECK (lon BETWEEN -180 AND 180),
    severity       TEXT NOT NULL,
    near_pakistan  BOOLEAN NOT NULL,
    batch_id       TEXT REFERENCES batches (batch_id),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT quakes_source_event_key UNIQUE (source, event_id)
);

CREATE INDEX quakes_event_time_idx ON quakes (event_time DESC);
CREATE INDEX quakes_updated_at_idx ON quakes (updated_at DESC);

-- Alerts shown on the dashboard. The unique constraint stops the same
-- alert from being created again when a batch is reprocessed.
CREATE TABLE alerts (
    id          BIGSERIAL PRIMARY KEY,
    source      TEXT NOT NULL,
    event_id    TEXT NOT NULL,
    level       TEXT NOT NULL,
    message     TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT alerts_once_per_level UNIQUE (source, event_id, level)
);

CREATE INDEX alerts_created_at_idx ON alerts (created_at DESC);
