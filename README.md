# Real-Time Event Analytics Platform

Streams live Wikimedia changes (edits, new pages, categorizations and more) through Kafka into PostgreSQL, aggregates
them per minute with Spark, and serves them through a REST API and a Grafana dashboard.

![CI](https://github.com/PranavSL/event-analytics-platform/actions/workflows/ci.yml/badge.svg)

<!-- TODO: save a screenshot as docs/dashboard.png, then uncomment. Let it run for an hour first, so the 3σ band shows.
![Grafana dashboard](docs/dashboard.png)
-->

## Architecture
```mermaid
flowchart LR
    W["Wikimedia SSE stream"] --> P["producer (Spring Boot)"]
    P -->|"key = wiki"| K[("Kafka: wikimedia.recentchange")]
    K --> C["consumer (Spring Boot)"]
    K --> S["Spark Structured Streaming"]
    C -->|"idempotent insert"| DB[("PostgreSQL")]
    C -.->|"invalid or repeatedly failing records"| D[("Kafka: dead-letter topic")]
    S -->|"1-min windows, upsert"| DB
    DB --> A["analytics API (Spring Boot)"]
    DB --> G["Grafana"]
```

## Quick start
You need Docker with Compose.

    git clone https://github.com/PranavSL/event-analytics-platform.git
    cd event-analytics-platform/infra
    cp .env.example .env     # the example passwords work for a local demo
    docker compose up -d --build

The first run also downloads and builds the images. After that, allow a few minutes until data appears.

| Open | What you'll see |
|---|---|
| [Grafana](http://localhost:3000) | The dashboard, no login: events per minute (bots vs humans), a 3σ band, top wikis, pipeline lag |
| [Swagger UI](http://localhost:8081/swagger-ui.html) | The API endpoints, ready to try out |
| [Kafka UI](http://localhost:8085) | Topics, messages and consumer groups |
| [Freshness](http://localhost:8081/api/v1/pipeline/freshness) | `"status":"OK"` when the newest event is at most 2 minutes old |

Dashboard panels show an error until Spark has created its table, and the 3σ band needs about 35 minutes of data.
`docker compose down` keeps all data; `docker compose down -v` deletes it.

## Design decisions and trade-offs
<!-- TODO: write Why and Trade-off in your own words. The comment below says where each decision lives.
1. producer/.../WikimediaStreamReader.java (handleLine)
2. consumer/.../EventRepository.java, consumer/.../application.yml (enable-auto-commit: false)
3. consumer/.../KafkaErrorHandlingConfig.java (InvalidEventException is not retried, other errors get 5 retries)
4. spark-jobs/wiki_stats_job.py (aggregate_windows, write_batch)
5. spark-jobs/wiki_stats_job.py (withWatermark)
-->
| Decision | Why | Trade-off |
|---|---|---|
| Kafka key = wiki | TODO | TODO |
| At-least-once consumer + `ON CONFLICT DO NOTHING` | TODO | TODO |
| Dead-letter topic, no retry for invalid records | TODO | TODO |
| Spark for the 1-minute windows | TODO | TODO |
| 2-minute watermark | TODO | TODO |

## Measured results
<!-- TODO: paste the table from Part 2, with the conditions: hardware, duration, input rate, stack settings. -->
TODO

## Testing
- **Unit tests** for event parsing, handling of stream lines and the health indicators.
- **Integration tests** with Testcontainers: the consumer against real Kafka and Postgres (storage, replays, invalid
  records), and the database migrations and most API endpoints against real Postgres.
- **CI** runs all of them on every pull request, and builds every Docker image of this repository.

The Spark job has no automated tests yet. To run the checks of one module you need JDK 21, plus Docker for
`consumer` and `api`:

    cd consumer
    ./mvnw -B verify

## Limitations and next steps
- **Single Kafka broker**, replication factor 1: no failover, and losing its volume loses the messages.
- **Events can be missed before Kafka.** The producer reconnects without a resume position, so events sent during a
  disconnect or while it is down are missed. Kafka sends that finally fail are logged, not repeated.
- **Demo-level security:** example passwords, no TLS, and no authentication on the API, Kafka or Kafka UI, whose
  ports are not limited to localhost.
- **The anomaly score ignores daily seasonality.** It only compares each minute with the hour before it.
- **Nothing watches the dead-letter topic**, and there is no tool to replay it.
- **The tables grow forever:** there is no retention or partitioning.

---

# Reference

## Anomaly detection
`GET http://localhost:8081/api/v1/stats/anomalies?minutes=180&threshold=3.0`

Returns the minutes whose event count is at least `threshold` standard deviations away from the mean of
the previous 60 minutes, as `SPIKE` or `DROP`. Missing minutes after the first recorded one count as zero.
The newest 3 minutes are not scored, and neither are minutes with a perfectly flat baseline. At least 30 of the previous
60 minutes must have recorded data, so the first 30 minutes after a long outage are not scored.

## Dashboard and passwords
The datasource and dashboard are loaded from `infra/grafana/`. To change the dashboard, edit the JSON file there; changes
can't be saved in the browser.

Grafana and the API read Postgres through read-only roles. To change their passwords, edit `infra/.env` and run
`docker compose up -d` again. `GRAFANA_ADMIN_PASSWORD` only applies when the Grafana volume is new.

Don't change `POSTGRES_PASSWORD` on an existing volume without running `ALTER ROLE` first: the apps would use the new
password while the database keeps the old one.

## Running the apps in the IDE
    docker compose up -d kafka postgres kafka-ui

- `kafka-ui` also triggers the job that creates the topics. Kafka does not create topics by itself.
- Postgres is on `localhost:5433`, not 5432, so it can't be confused with a Postgres installed on the host.
- The API needs `DB_PASSWORD` set to the value of `API_DB_PASSWORD`. The consumer needs
  `SPRING_DATASOURCE_PASSWORD` if `POSTGRES_PASSWORD` is not `analytics`.
- Don't run an app in the IDE and in Docker at the same time. With two producers every event is
  in Kafka twice: `wiki_events` ignores the copies, but the Spark aggregates count them.
- This does not start Spark, so the stats endpoints fail on a new volume. Start the consumer in the IDE, then run
  `docker compose up -d --build --no-deps spark-job`.
- After changing the code of one app, rebuild its container with `docker compose up -d --build <service>`.
