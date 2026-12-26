package de.pranav.api;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.transaction.annotation.Transactional;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Timestamp;

import static org.hamcrest.Matchers.closeTo;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * "Age n" is the minute that started n minutes before the current one.
 * The transaction freezes now() in Postgres, so seeding and querying always agree on the current minute.
 */
@SpringBootTest(properties = "spring.sql.init.mode=always")
@AutoConfigureMockMvc
@Testcontainers
@Transactional
class AnomalyApiIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16");

    @DynamicPropertySource
    static void database(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
    }

    @Autowired
    MockMvc mvc;

    @Autowired
    JdbcTemplate jdbc;

    @BeforeEach
    void clear() {
        jdbc.execute("TRUNCATE wiki_stats_1m");
    }

    @Test
    void findsOneSpike() throws Exception {
        seedSpikeAtAge10();

        anomalies("")
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].minute").value(minuteAtAge(10)))
                .andExpect(jsonPath("$[0].events").value(300))
                .andExpect(jsonPath("$[0].baselineMean").value(100.0))
                .andExpect(jsonPath("$[0].baselineStd").value(closeTo(10.084, 0.001)))
                .andExpect(jsonPath("$[0].zScore").value(closeTo(19.83, 0.01)))
                .andExpect(jsonPath("$[0].direction").value("SPIKE"));
    }

    @Test
    void flatSeriesReturnsNothing() throws Exception {
        seedFlat(70, 3);

        anomalies("").andExpect(jsonPath("$.length()").value(0));
    }

    @Test
    void spikeOnPerfectlyFlatBaselineHasNoVerdict() throws Exception {
        seedFlat(70, 4);
        seed(3, 300);

        anomalies("").andExpect(jsonPath("$.length()").value(0));
    }

    @Test
    void gapIsTreatedAsZero() throws Exception {
        seedNormal(70, 11);
        seedNormal(9, 3);

        anomalies("")
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].minute").value(minuteAtAge(10)))
                .andExpect(jsonPath("$[0].events").value(0))
                .andExpect(jsonPath("$[0].zScore").value(closeTo(-9.92, 0.01)))
                .andExpect(jsonPath("$[0].direction").value("DROP"));
    }

    @Test
    void newestThreeMinutesAreNeverScored() throws Exception {
        seedNormal(70, 3);
        seed(2, 1000);
        seed(1, 1000);
        seed(0, 1000);

        anomalies("").andExpect(jsonPath("$.length()").value(0));
    }

    @Test
    void minuteJustOlderThanThreeMinutesIsScored() throws Exception {
        seedNormal(70, 4);
        seed(3, 300);

        anomalies("")
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].minute").value(minuteAtAge(3)));
    }

    @Test
    void noVerdictWith29BaselinePoints() throws Exception {
        seedNormal(32, 4);
        seed(3, 300);

        anomalies("").andExpect(jsonPath("$.length()").value(0));
    }

    @Test
    void verdictWith30BaselinePoints() throws Exception {
        seedNormal(33, 4);
        seed(3, 300);

        anomalies("")
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].direction").value("SPIKE"));
    }

    @Test
    void thresholdIsApplied() throws Exception {
        seedNormal(70, 11);
        seed(10, 140); // z is about 3.97
        seedNormal(9, 3);

        anomalies("").andExpect(jsonPath("$.length()").value(1));
        anomalies("?threshold=5").andExpect(jsonPath("$.length()").value(0));
    }

    @Test
    void minutesLimitsScoredRangeButNotBaseline() throws Exception {
        seedSpikeAtAge10();

        anomalies("?minutes=5").andExpect(jsonPath("$.length()").value(0));
        anomalies("?minutes=15")
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].baselineMean").value(100.0));
    }

    @Test
    void restartAfterLongOutageHasNoVerdictUntilHistoryIsRebuilt() throws Exception {
        seedNormal(200, 191);
        seedNormal(20, 3);

        anomalies("").andExpect(jsonPath("$.length()").value(0));
    }

    @Test
    void baselineIgnoresMinutesOlderThan60() throws Exception {
        for (int age = 100; age >= 71; age--) {
            seed(age, 1000);
        }
        seedSpikeAtAge10();

        // minutes=15 leaves out the real drop from 1000 to about 100 at age 70
        anomalies("?minutes=15")
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].minute").value(minuteAtAge(10)))
                .andExpect(jsonPath("$[0].baselineMean").value(100.0))
                .andExpect(jsonPath("$[0].baselineStd").value(closeTo(10.084, 0.001)));
    }

    @Test
    void minutesDefaultsTo180() throws Exception {
        seedNormal(245, 182);
        seed(181, 300);
        seed(180, 90);
        seed(179, 300);
        seedNormal(178, 3);

        anomalies("")
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].minute").value(minuteAtAge(179)));
    }

    @Test
    void thresholdDefaultsTo3() throws Exception {
        seedNormal(70, 11);
        seed(10, 130); // z is about 2.97
        seedNormal(9, 3);
        anomalies("").andExpect(jsonPath("$.length()").value(0));

        jdbc.update("UPDATE wiki_stats_1m SET event_count = 131 WHERE event_count = 130"); // z is about 3.07
        anomalies("").andExpect(jsonPath("$.length()").value(1));
    }

    @ParameterizedTest
    @ValueSource(strings = {"minutes=1", "minutes=1440", "threshold=1.0", "threshold=10.0"})
    void acceptsParametersAtTheLimits(String query) throws Exception {
        anomalies("?" + query);
    }

    @Test
    void emptyTableReturnsNothing() throws Exception {
        anomalies("").andExpect(jsonPath("$.length()").value(0));
    }

    @ParameterizedTest
    @ValueSource(strings = {"minutes=0", "minutes=1441", "threshold=0.9", "threshold=10.1"})
    void rejectsOutOfRangeParameters(String query) throws Exception {
        mvc.perform(get("/api/v1/stats/anomalies?" + query))
                .andExpect(status().isBadRequest());
    }

    private ResultActions anomalies(String query) throws Exception {
        return mvc.perform(get("/api/v1/stats/anomalies" + query)).andExpect(status().isOk());
    }

    /** The spike minute is split over two rows, which must be summed. */
    private void seedSpikeAtAge10() {
        seedNormal(70, 11);
        seed(10, "enwiki", false, 200);
        seed(10, "dewiki", true, 100);
        seedNormal(9, 3);
    }

    /** Alternates 90 and 110: 60 such minutes have mean 100 and a sample stddev of about 10.084. */
    private void seedNormal(int oldestAge, int newestAge) {
        for (int age = oldestAge; age >= newestAge; age--) {
            seed(age, age % 2 == 0 ? 90 : 110);
        }
    }

    private void seedFlat(int oldestAge, int newestAge) {
        for (int age = oldestAge; age >= newestAge; age--) {
            seed(age, 100);
        }
    }

    private void seed(int age, long events) {
        seed(age, "enwiki", false, events);
    }

    private void seed(int age, String wiki, boolean bot, long events) {
        jdbc.update("""
                INSERT INTO wiki_stats_1m
                  (window_start, wiki, event_type, is_bot, event_count, bytes_changed)
                VALUES (date_trunc('minute', now()) - ? * interval '1 minute', ?, 'edit', ?, ?, 0)
                """, age, wiki, bot, events);
    }

    private String minuteAtAge(int age) {
        return jdbc.queryForObject(
                "SELECT date_trunc('minute', now()) - ? * interval '1 minute'", Timestamp.class, age)
                .toInstant().toString();
    }
}
