# Event Analytics Platform
Wikimedia SSE -> producer -> Kafka -> consumer -> Postgres `wiki_events`
Kafka -> spark-jobs (PySpark) -> Postgres `wiki_stats_1m` -> api (port 8081)

# Commands (inside the module folder, PowerShell)
- Full check: ./mvnw -B verify   (integration tests need Docker Desktop running)
- One class: ./mvnw -B test -Dtest=EventParserTest
- Infra: docker compose -f infra/docker-compose.yml up -d

# Conventions
- Never commit to main. Branches feat/ fix/ chore/. Conventional Commits. Squash-merge PRs.
- Java 21, constructor injection, JdbcTemplate (no JPA).
- DB changes = new Flyway migration in consumer/src/main/resources/db/migration. Never edit an existing V*.sql.
- Tests touching Kafka/Postgres use Testcontainers. No Thread.sleep, use Awaitility.

# Gotchas
- Kafka listeners: localhost:9092 from the host, kafka:19092 inside Docker.
- Event identity is meta.id. The top-level `id` is only unique per wiki.
- Everything is UTC.
- Table DDL exists in 3 places (consumer migration, Spark job, api test schema.sql). Change all three.