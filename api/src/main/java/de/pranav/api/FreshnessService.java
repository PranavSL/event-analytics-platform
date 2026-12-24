package de.pranav.api;

import de.pranav.api.Dtos.Freshness;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
public class FreshnessService {

    private final StatsRepository repository;
    private final long staleAfterSeconds;

    public FreshnessService(StatsRepository repository,
                            @Value("${app.freshness.stale-after-seconds}") long staleAfterSeconds) {
        this.repository = repository;
        this.staleAfterSeconds = staleAfterSeconds;
    }

    public Freshness current() {
        var row = repository.freshness();
        if (row.latestEventTime() == null) {
            return new Freshness("NO_DATA", null, null, null, 0, 0.0);
        }
        String status = row.lagSeconds() > staleAfterSeconds ? "STALE" : "OK";
        return new Freshness(status, row.latestEventTime(), row.latestIngestedAt(),
                row.lagSeconds(), row.ingestedLastMinute(), row.ingestedLastMinute() / 60.0);
    }
}