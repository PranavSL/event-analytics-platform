package de.pranav.consumer;

import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.health.Status;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ListenerHealthIndicatorTest {

    private final KafkaListenerEndpointRegistry registry = mock(KafkaListenerEndpointRegistry.class);
    private final MessageListenerContainer container = mock(MessageListenerContainer.class);
    private final ListenerHealthIndicator indicator = new ListenerHealthIndicator(registry);

    @Test
    void upWhenRunningWithPartitions() {
        givenContainer(true, List.of(new TopicPartition("t", 0)));

        assertThat(indicator.health().getStatus()).isEqualTo(Status.UP);
    }

    @Test
    void downWithoutAssignedPartitions() {
        givenContainer(true, List.of());

        assertThat(indicator.health().getStatus()).isEqualTo(Status.DOWN);
    }

    @Test
    void downWhenStopped() {
        givenContainer(false, List.of(new TopicPartition("t", 0)));

        assertThat(indicator.health().getStatus()).isEqualTo(Status.DOWN);
    }

    @Test
    void downWithoutListeners() {
        when(registry.getListenerContainers()).thenReturn(List.of());

        assertThat(indicator.health().getStatus()).isEqualTo(Status.DOWN);
    }

    private void givenContainer(boolean running, List<TopicPartition> partitions) {
        when(container.isRunning()).thenReturn(running);
        when(container.getAssignedPartitions()).thenReturn(partitions);
        when(registry.getListenerContainers()).thenReturn(List.of(container));
    }
}
