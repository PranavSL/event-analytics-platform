package de.pranav.api;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = "spring.sql.init.mode=always")
@AutoConfigureMockMvc
@Testcontainers
class StatsApiIntegrationTest {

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
    void seed() {
        jdbc.execute("TRUNCATE wiki_stats_1m, wiki_events");
        jdbc.update("""
                INSERT INTO wiki_stats_1m
                  (window_start, wiki, event_type, is_bot, event_count, bytes_changed) VALUES
                (date_trunc('minute', now()) - interval '2 minutes', 'enwiki', 'edit', false, 100, 5000),
                (date_trunc('minute', now()) - interval '2 minutes', 'enwiki', 'edit', true,   50,  100),
                (date_trunc('minute', now()) - interval '2 minutes', 'dewiki', 'edit', false,  30,  200),
                (date_trunc('minute', now()) - interval '3 hours',   'frwiki', 'edit', false, 999,    0)
                """);
    }

    @Test
    void topWikisIncludesBotsAndIgnoresOldWindows() throws Exception {
        mvc.perform(get("/api/v1/stats/top-wikis?minutes=60&limit=5&includeBots=true"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(2))
                .andExpect(jsonPath("$[0].wiki").value("enwiki"))
                .andExpect(jsonPath("$[0].events").value(150))
                .andExpect(jsonPath("$[1].wiki").value("dewiki"));
    }

    @Test
    void topWikisCanExcludeBots() throws Exception {
        mvc.perform(get("/api/v1/stats/top-wikis?minutes=60&limit=5&includeBots=false"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].wiki").value("enwiki"))
                .andExpect(jsonPath("$[0].events").value(100));
    }

    @Test
    void eventsPerMinuteSplitsBotAndHumanTraffic() throws Exception {
        mvc.perform(get("/api/v1/stats/events-per-minute?minutes=60"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].events").value(180))
                .andExpect(jsonPath("$[0].botEvents").value(50))
                .andExpect(jsonPath("$[0].humanEvents").value(130));
    }

    @Test
    void rejectsOutOfRangeLimit() throws Exception {
        mvc.perform(get("/api/v1/stats/top-wikis?limit=1000"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void freshnessReportsNoDataWhenNothingWasIngested() throws Exception {
        mvc.perform(get("/api/v1/pipeline/freshness"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("NO_DATA"));
    }

    @Test
    void freshnessReportsStaleWhenLatestEventIsOld() throws Exception {
        jdbc.update("""
                INSERT INTO wiki_events (event_id, event_time, wiki, event_type, is_bot,
                                         kafka_partition, kafka_offset)
                VALUES (gen_random_uuid(), now() - interval '10 minutes', 'enwiki', 'edit', false, 0, 0)
                """);

        mvc.perform(get("/api/v1/pipeline/freshness"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("STALE"));
    }
}