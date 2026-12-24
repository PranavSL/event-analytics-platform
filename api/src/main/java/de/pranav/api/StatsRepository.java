package de.pranav.api;

import de.pranav.api.Dtos.EditorStat;
import de.pranav.api.Dtos.MinuteStat;
import de.pranav.api.Dtos.WikiStat;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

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