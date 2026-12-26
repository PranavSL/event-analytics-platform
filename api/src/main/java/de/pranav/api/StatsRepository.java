package de.pranav.api;

import de.pranav.api.Dtos.Anomaly;
import de.pranav.api.Dtos.Direction;
import de.pranav.api.Dtos.EditorStat;
import de.pranav.api.Dtos.MinuteStat;
import de.pranav.api.Dtos.WikiStat;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;

@Repository
public class StatsRepository {

    public record FreshnessRow(Instant latestEventTime, Instant latestIngestedAt,
                               Long lagSeconds, long ingestedLastMinute) {}

    private final JdbcTemplate jdbc;

    public StatsRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** Precomputed by Spark, so this is a cheap read. */
    public List<MinuteStat> eventsPerMinute(int minutes) {
        return jdbc.query("""
                SELECT window_start,
                       sum(event_count)::bigint AS events,
                       coalesce(sum(event_count) FILTER (WHERE is_bot), 0)::bigint AS bot_events
                FROM wiki_stats_1m
                WHERE window_start >= now() - ? * interval '1 minute'
                GROUP BY window_start
                ORDER BY window_start
                """,
                (rs, i) -> {
                    long events = rs.getLong("events");
                    long bots = rs.getLong("bot_events");
                    return new MinuteStat(rs.getTimestamp("window_start").toInstant(),
                            events, bots, events - bots);
                },
                minutes);
    }

    public List<WikiStat> topWikis(int minutes, int limit, boolean includeBots) {
        return jdbc.query("""
                SELECT wiki,
                       sum(event_count)::bigint   AS events,
                       sum(bytes_changed)::bigint AS bytes_changed
                FROM wiki_stats_1m
                WHERE window_start >= now() - ? * interval '1 minute'
                  AND (? OR NOT is_bot)
                GROUP BY wiki
                ORDER BY events DESC
                LIMIT ?
                """,
                (rs, i) -> new WikiStat(rs.getString("wiki"), rs.getLong("events"),
                        rs.getLong("bytes_changed")),
                minutes, includeBots, limit);
    }

    /** Spark doesn't aggregate by user, so this one is computed on demand from the raw table. */
    public List<EditorStat> topEditors(int minutes, int limit) {
        return jdbc.query("""
                SELECT username,
                       count(*) AS edits,
                       coalesce(sum(length_new - length_old), 0)::bigint AS bytes_changed
                FROM wiki_events
                WHERE event_time >= now() - ? * interval '1 minute'
                  AND username IS NOT NULL
                  AND NOT is_bot
                  AND event_type IN ('edit', 'new')
                GROUP BY username
                ORDER BY edits DESC
                LIMIT ?
                """,
                (rs, i) -> new EditorStat(rs.getString("username"), rs.getLong("edits"),
                        rs.getLong("bytes_changed")),
                minutes, limit);
    }

    /**
     * Rolling z-score of each minute against the 60 minutes before it.
     * Missing minutes after the first recorded one count as zero in the mean and stddev, but not towards
     * the 30 required baseline points. Otherwise normal traffic after a long outage would look like spikes.
     * The newest 3 minutes are skipped because Spark may still be updating them.
     * A perfectly flat baseline (stddev 0) gives no verdict.
     */
    public List<Anomaly> anomalies(int minutes, BigDecimal threshold) {
        return jdbc.query("""
                WITH series AS (
                    SELECT m.minute,
                           coalesce(sum(s.event_count), 0)::bigint AS events,
                           count(s.window_start) > 0 AS recorded
                    FROM generate_series(
                             greatest(date_trunc('minute', now()) - (? + 60) * interval '1 minute',
                                      (SELECT min(window_start) FROM wiki_stats_1m)),
                             date_trunc('minute', now()) - interval '3 minutes',
                             interval '1 minute') AS m(minute)
                    LEFT JOIN wiki_stats_1m s
                           ON s.window_start = m.minute
                          -- redundant for the result; lets Postgres range-scan the primary key
                          AND s.window_start >= date_trunc('minute', now()) - (? + 60) * interval '1 minute'
                    GROUP BY m.minute
                ), baseline AS (
                    SELECT minute, events,
                           count(*) FILTER (WHERE recorded) OVER w AS points,
                           avg(events) OVER w AS mean,
                           stddev_samp(events) OVER w AS std
                    FROM series
                    WINDOW w AS (ORDER BY minute ROWS BETWEEN 60 PRECEDING AND 1 PRECEDING)
                ), scored AS (
                    SELECT minute, events, mean, std, (events - mean) / nullif(std, 0) AS z
                    FROM baseline
                    WHERE points >= 30
                      AND minute >= now() - ? * interval '1 minute'
                )
                SELECT minute, events, mean, std, z
                FROM scored
                WHERE abs(z) >= ?
                ORDER BY minute
                """,
                (rs, i) -> {
                    double z = rs.getDouble("z");
                    return new Anomaly(rs.getTimestamp("minute").toInstant(), rs.getLong("events"),
                            rs.getDouble("mean"), rs.getDouble("std"), z,
                            z > 0 ? Direction.SPIKE : Direction.DROP);
                },
                minutes, minutes, minutes, threshold);
    }

    /** Lag is computed with the database clock, so there is no clock skew between machines. */
    public FreshnessRow freshness() {
        return jdbc.queryForObject("""
                SELECT max(event_time)  AS latest_event_time,
                       max(ingested_at) AS latest_ingested_at,
                       extract(epoch FROM (now() - max(event_time)))::bigint AS lag_seconds,
                       count(*) FILTER (WHERE ingested_at >= now() - interval '1 minute')
                           AS ingested_last_minute
                FROM wiki_events
                WHERE event_time >= now() - interval '1 hour'
                """,
                (rs, i) -> new FreshnessRow(
                        instant(rs, "latest_event_time"),
                        instant(rs, "latest_ingested_at"),
                        rs.getObject("lag_seconds", Long.class),
                        rs.getLong("ingested_last_minute")));
    }

    private static Instant instant(ResultSet rs, String column) throws SQLException {
        Timestamp ts = rs.getTimestamp(column);
        return ts == null ? null : ts.toInstant();
    }
}