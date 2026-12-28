-- 1. Throughput over the last 60 closed minutes (events/s)
SELECT sum(event_count) / 3600.0 AS events_per_sec
FROM wiki_stats_1m
WHERE window_start >= date_trunc('minute', now()) - interval '63 minutes'
  AND window_start <  date_trunc('minute', now()) - interval '3 minutes'
  AND wiki <> 'spiketestwiki';

-- 2. End-to-end latency, live rows only (never old backlog)
SELECT percentile_cont(0.5)  WITHIN GROUP (ORDER BY ingested_at - event_time) AS p50,
       percentile_cont(0.95) WITHIN GROUP (ORDER BY ingested_at - event_time) AS p95,
       percentile_cont(0.99) WITHIN GROUP (ORDER BY ingested_at - event_time) AS p99
FROM wiki_events
WHERE ingested_at > now() - interval '30 minutes';

-- 3. Spark totals vs raw totals over 55 closed minutes
WITH raw AS (
  SELECT count(*) AS n FROM wiki_events
  WHERE event_time >= date_trunc('minute', now()) - interval '58 minutes'
    AND event_time <  date_trunc('minute', now()) - interval '3 minutes'),
agg AS (
  SELECT sum(event_count) AS n FROM wiki_stats_1m
  WHERE window_start >= date_trunc('minute', now()) - interval '58 minutes'
    AND window_start <  date_trunc('minute', now()) - interval '3 minutes'
    AND wiki <> 'spiketestwiki')
SELECT raw.n AS raw_events, agg.n AS spark_events,
       round(100.0 * (agg.n - raw.n) / raw.n, 3) AS pct_diff
FROM raw, agg;

-- 4. Volume
SELECT count(*), min(event_time), max(event_time) FROM wiki_events;