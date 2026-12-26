package de.pranav.producer;

import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.health.Status;

import java.time.Duration;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class StreamHealthIndicatorTest {

    private final WikimediaStreamReader reader = mock(WikimediaStreamReader.class);
    private final StreamHealthIndicator indicator =
            new StreamHealthIndicator(reader, Duration.ofSeconds(60));

    @Test
    void downBeforeTheFirstSend() {
        assertThat(indicator.health().getStatus()).isEqualTo(Status.DOWN);
    }

    @Test
    void upAfterARecentSend() {
        when(reader.lastSuccessfulSend()).thenReturn(Instant.now().minusSeconds(10));

        assertThat(indicator.health().getStatus()).isEqualTo(Status.UP);
    }

    @Test
    void downWhenTheLastSendIsTooOld() {
        when(reader.lastSuccessfulSend()).thenReturn(Instant.now().minusSeconds(90));

        assertThat(indicator.health().getStatus()).isEqualTo(Status.DOWN);
    }
}
