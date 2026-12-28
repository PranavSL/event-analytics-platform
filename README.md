# Real-Time Event Analytics Platform

Streams live Wikimedia changes (edits, new pages, categorizations and more) through Kafka into PostgreSQL, aggregates
them per minute with Spark, and serves them through a REST API and a Grafana dashboard.

![CI](https://github.com/PranavSL/event-analytics-platform/actions/workflows/ci.yml/badge.svg)

![Grafana dashboard: pipeline lag, top wikis, events per minute](docs/images/dashboard.png)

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
| Decision | Why | Trade-off |
|---|---|---|
| Kafka key = `wiki` | Events of one wiki stay in order inside one partition, and Spark and the consumer see them together. | Traffic is skewed: two wikis (commonswiki, wikidatawiki) made up 57% and 63% of the events in the two hours I checked, so one partition is hotter than the others. |
| At-least-once consumer + `ON CONFLICT DO NOTHING` | Offsets are committed only after the insert (`enable-auto-commit: false`), so a crash replays records but never loses them. The insert is idempotent on `event_id = meta.id`. | Duplicates reach the database on every replay and are discarded there. Exactly-once would need transactions, which this volume doesn't justify. |
| Dead-letter topic, no retry for invalid records | A malformed record will never become valid, so retrying is pointless. Transient errors (DB down) get 5 retries with exponential backoff, then go to the DLT. | One listener thread: a retrying record pauses all partitions for up to ~16 s. Nothing monitors or replays the DLT yet. |
| Spark for the 1-minute windows | Windowing, late data and state handling come built in, and the checkpoint survives restarts. | Heavy for this load (about 1.5 GB RAM), and SQL window queries could do the same job. I chose Spark because it is the technology I wanted to learn. |
| 2-minute watermark | Late events are still counted for 2 minutes, and `update` mode plus the upsert corrects earlier results. | Events later than 2 minutes are dropped from aggregates, and the newest minutes are still changing. |

## Measured results
Measured on one laptop (Intel Core i5-9300H, 8 logical processors, 15.9 GB RAM, Docker Desktop limited to 7.5 GB), with
the whole stack in Docker Compose and the settings from `infra/docker-compose.yml`. The input is live Wikimedia traffic,
not a synthetic load. The stack had been up for several hours. The queries are in
[`docs/measure.sql`](docs/measure.sql).

| Metric | Result | How it was measured |
|---|---|---|
| Throughput | **51.0 events/s** (about 3,060 per minute) | Sum of `event_count` in `wiki_stats_1m` over the last 60 closed minutes |
| Latency p50 / p95 / p99 | **6.0 s / 6.3 s / 6.4 s** | `ingested_at - event_time` of the rows ingested in the last 30 minutes |
| Spark vs raw rows | **170,144 vs 170,144** (0.000% difference) | Events in `wiki_events` vs the sum of Spark's windows, over 55 closed minutes |
| Memory | **about 3.5 GiB** for all 8 containers | `docker stats`, one snapshot. Spark used 1.23 of its 1.5 GiB, Kafka 0.81 of 1 GiB |
| CPU | Kafka 10%, every other container below 5% | The same snapshot |

How to read these numbers:
- **This is not a capacity test.** The rate is whatever Wikimedia sends. It varies over the day: an earlier 60-minute
  window, about an hour and a half before, gave 39 events/s. The idle CPU suggests the stack has headroom, but I have not
  pushed it to find its limit.
- **Latency starts at Wikimedia's own timestamp** (`meta.dt`), so it includes the delay inside Wikimedia before the
  event reaches this pipeline. The spread is tiny (half a second from p50 to p99), which points to a mostly fixed delay
  at the source. I have not separated the two parts. Storing Kafka's record timestamp next to `ingested_at` would do it.
- **The aggregates match the raw rows exactly**, so the Spark windows lose and double-count nothing in this run.

## Failure handling
Three situations I provoked or ran into while running the stack:

- **A malformed record.** I wrote the text `not-json` into the topic by hand. The consumer rejected it without retrying
  (retrying cannot fix it) and moved it to the dead-letter topic, and the stream kept flowing.
- **A stalled pipeline.** `/api/v1/pipeline/freshness` turns from `OK` to `STALE` when the newest event is more than
  120 seconds old, measured with the database clock. The screenshot below shows 160 seconds without events.
- **Wikimedia's own test events.** See [Findings](#findings).

![Dead-letter topic in Kafka UI](docs/images/dlt.png)

The six messages above `not-json` are Wikimedia's hourly synthetic "canary" events. The first version of the consumer
dead-lettered them too, which is how I found out about them.

![Freshness endpoint reporting STALE](docs/images/freshness-stale.png)

## Findings
Things the logs showed during a long run:

1. **Hourly canary events.** Every hour at :15 Wikimedia puts two synthetic events into the stream (`meta.domain` is
   `canary`, and they have no `wiki` field). The consumer rejected them as `MISSING_FIELD: wiki` and sent them to the
   dead-letter topic. Fix: the consumer now skips canary events explicitly. The dead-letter topic received no new
   messages in the following hours.
2. **A reconnect delay that never reset.** Wikimedia closes the stream about every 15 minutes. The producer doubled its
   reconnect delay on every drop, up to 30 s, and never reset it after a successful connection. In the logs it read
   1 s, 2 s, 4 s ... 30 s and stayed there, so each drop lost up to 30 s of events (roughly 3% of all events, by my
   estimate). Fix: reset the delay once the connection is up. Since then every reconnect in the log takes 1 s.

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
  disconnect (about a second, roughly every 15 minutes) or while it is down are missed. Kafka sends that finally fail are logged, not repeated.
- **Demo-level security:** example passwords, no TLS, and no authentication on the API, Kafka or Kafka UI, whose
  ports are not limited to localhost.
- **The anomaly score ignores daily seasonality.** It only compares each minute with the hour before it.
- **Nothing watches the dead-letter topic**, and there is no tool to replay it.
- **Spark has little memory headroom:** it used about 80% of its 1.5 GiB limit during the measurement.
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
