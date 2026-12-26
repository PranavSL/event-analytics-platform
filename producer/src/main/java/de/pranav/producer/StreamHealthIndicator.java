package de.pranav.producer;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;

/** UP only while events are really arriving in Kafka, not just while the process is running. */
@Component
public class StreamHealthIndicator implements HealthIndicator {

    private final WikimediaStreamReader reader;
    private final Duration maxSilence;

    public StreamHealthIndicator(WikimediaStreamReader reader,
                                 @Value("${app.health.max-silence}") Duration maxSilence) {
        this.reader = reader;
        this.maxSilence = maxSilence;
    }

    @Override
    public Health health() {
        Instant last = reader.lastSuccessfulSend();
        if (last == null) {
            return Health.down().withDetail("reason", "no event sent yet").build();
        }
        boolean recent = last.isAfter(Instant.now().minus(maxSilence));
        return (recent ? Health.up() : Health.down()).withDetail("lastSuccessfulSend", last).build();
    }
}
