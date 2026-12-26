package de.pranav.consumer;

import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.FlywayException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Testcontainers
class MigrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16");

    private DriverManagerDataSource dataSource;
    private JdbcTemplate jdbc;

    @BeforeEach
    void emptyDatabase() {
        dataSource = new DriverManagerDataSource(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        jdbc = new JdbcTemplate(dataSource);
        jdbc.execute("DROP SCHEMA public CASCADE");
        jdbc.execute("CREATE SCHEMA public");
    }

    @Test
    void emptyDatabaseGetsTableAndIndexes() {
        migrate();

        assertThat(eventIndexes()).contains("idx_events_time", "idx_events_wiki_time");
    }

    @Test
    void legacyTableEndsUpLikeANewOne() {
        migrate();
        List<String> expectedColumns = eventColumns();
        emptyDatabase();
        jdbc.execute("""
                CREATE TABLE wiki_events (
                    event_id        UUID PRIMARY KEY,
                    event_time      TIMESTAMP    NOT NULL,
                    wiki            VARCHAR(50)  NOT NULL,
                    event_type      VARCHAR(50)  NOT NULL,
                    namespace       INT,
                    title           TEXT,
                    username        VARCHAR(255),
                    is_bot          BOOLEAN      NOT NULL,
                    is_minor        BOOLEAN,
                    length_old      INT,
                    length_new      INT,
                    kafka_partition INT          NOT NULL,
                    kafka_offset    BIGINT       NOT NULL)
                """);
        jdbc.execute("""
                INSERT INTO wiki_events
                  (event_id, event_time, wiki, event_type, is_bot, kafka_partition, kafka_offset)
                VALUES (gen_random_uuid(), '2026-01-01 12:00:00', 'enwiki', 'edit', false, 0, 0)
                """);

        migrate();

        assertThat(eventColumns()).isEqualTo(expectedColumns);
        assertThat(eventIndexes()).contains("idx_events_time", "idx_events_wiki_time");
        // The old values were UTC and must still mean the same moment
        assertThat(jdbc.queryForObject("SELECT event_time FROM wiki_events", Timestamp.class).toInstant())
                .isEqualTo(Instant.parse("2026-01-01T12:00:00Z"));
    }

    @Test
    void failsInsteadOfSilentlySkippingWikiEvents() {
        // Spark created its table first, so Flyway baselines at V1 and never runs it
        jdbc.execute("CREATE TABLE wiki_stats_1m (window_start TIMESTAMPTZ)");

        assertThatThrownBy(this::migrate)
                .isInstanceOf(FlywayException.class)
                .hasMessageContaining("wiki_events");
    }

    /** Same settings as application.yml. */
    private void migrate() {
        Flyway.configure().dataSource(dataSource).baselineOnMigrate(true).load().migrate();
    }

    private List<String> eventColumns() {
        return jdbc.queryForList("""
                SELECT concat_ws(' ', column_name, data_type, is_nullable, column_default)
                FROM information_schema.columns
                WHERE table_name = 'wiki_events'
                ORDER BY ordinal_position
                """, String.class);
    }

    private List<String> eventIndexes() {
        return jdbc.queryForList(
                "SELECT indexname FROM pg_indexes WHERE tablename = 'wiki_events'", String.class);
    }
}
