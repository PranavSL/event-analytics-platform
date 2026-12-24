CREATE TABLE IF NOT EXISTS wiki_events (
    event_id        UUID        PRIMARY KEY,
    event_time      TIMESTAMPTZ NOT NULL,
    wiki            TEXT        NOT NULL,
    event_type      TEXT        NOT NULL,
    namespace       INT,
    title           TEXT,
    username        TEXT,
    is_bot          BOOLEAN     NOT NULL,
    is_minor        BOOLEAN,
    length_old      INT,
    length_new      INT,
    kafka_partition INT         NOT NULL,
    kafka_offset    BIGINT      NOT NULL,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS wiki_stats_1m (
    window_start  TIMESTAMPTZ NOT NULL,
    wiki          TEXT        NOT NULL,
    event_type    TEXT        NOT NULL,
    is_bot        BOOLEAN     NOT NULL,
    event_count   BIGINT      NOT NULL,
    bytes_changed BIGINT      NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, wiki, event_type, is_bot)
);