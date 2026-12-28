package de.pranav.producer;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class WikimediaStreamReaderTest {

    private final KafkaTemplate<String, String> kafka = mockTemplate();
    private final WikimediaStreamReader reader =
            new WikimediaStreamReader(kafka, "test-topic", "http://unused", "test-agent");

    @Test
    void forwardsDataLinesKeyedByWiki() {
        String json = "{\"wiki\":\"enwiki\",\"type\":\"edit\"}";

        reader.handleLine("data: " + json);

        verify(kafka).send("test-topic", "enwiki", json);
    }

    @Test
    void recordsOnlySuccessfulSends() {
        when(kafka.send(anyString(), any(), any()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker down")))
                .thenReturn(CompletableFuture.completedFuture(null));

        reader.handleLine("data: {\"wiki\":\"enwiki\"}");
        assertThat(reader.lastSuccessfulSend()).isNull();

        reader.handleLine("data: {\"wiki\":\"enwiki\"}");
        assertThat(reader.lastSuccessfulSend()).isNotNull();
    }

    @Test
    void ignoresNonDataLines() {
        reader.handleLine("event: message");
        reader.handleLine(": heartbeat");
        reader.handleLine("");

        verifyNoInteractions(kafka);
    }

    @Test
    void skipsUnparseableJson() {
        reader.handleLine("data: {broken");

        verifyNoInteractions(kafka);
    }

    @Test
    void resetsBackoffOnceConnectedEvenIfTheStreamDropsLater() throws Exception {
        assertThat(backoffAfterFailedStream(200)).isEqualTo(WikimediaStreamReader.INITIAL_BACKOFF_MS);
    }

    @Test
    void keepsBackoffWhenTheConnectionIsRejected() throws Exception {
        assertThat(backoffAfterFailedStream(503)).isEqualTo(30_000);
    }

    /** Starts at the maximum delay and streams from a server that hangs up mid-body. */
    private long backoffAfterFailedStream(int status) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            exchange.sendResponseHeaders(status, 1_000);   // promises more bytes than it sends
            exchange.getResponseBody().write(": heartbeat\n".getBytes(StandardCharsets.UTF_8));
            exchange.getResponseBody().flush();
            exchange.close();
        });
        server.start();
        try {
            String url = "http://" + server.getAddress().getAddress().getHostAddress()
                    + ":" + server.getAddress().getPort() + "/";
            var streamReader = new WikimediaStreamReader(kafka, "test-topic", url, "test-agent");
            streamReader.backoffMs = 30_000;

            assertThatThrownBy(streamReader::streamOnce).isInstanceOf(Exception.class);

            return streamReader.backoffMs;
        } finally {
            server.stop(0);
        }
    }

    @SuppressWarnings("unchecked")
    private static KafkaTemplate<String, String> mockTemplate() {
        KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
        when(template.send(anyString(), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        return template;
    }
}