package de.pranav.api;

import java.time.Instant;

public final class Dtos {

    private Dtos() {}

    public record MinuteStat(Instant windowStart, long events, long botEvents, long humanEvents) {}

    public record WikiStat(String wiki, long events, long bytesChanged) {}

    public record EditorStat(String username, long edits, long bytesChanged) {}

    public record Freshness(String status,
                            Instant latestEventTime,
                            Instant latestIngestedAt,
                            Long secondsSinceLatestEvent,
                            long eventsLastMinute,
                            double eventsPerSecond) {}
}