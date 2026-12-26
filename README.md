![CI](https://github.com/PranavSL/event-analytics-platform/actions/workflows/ci.yml/badge.svg)
# Real-Time Event Analytics Platform

Streams live Wikimedia edit events through Kafka into PostgreSQL, with aggregation and analytics on top.

## Architecture
Wikimedia SSE → Spring Boot producer → Kafka → Spring Boot consumer → PostgreSQL

## Run locally
    cd infra
    cp .env.example .env     # first time only, then set both passwords
    docker compose up -d

This starts Kafka, the producer, the Spark job, Postgres and Grafana. Every `docker compose` command needs `.env`.
The producer runs in Docker, so don't also start it from the IDE: every event would be counted twice.
After changing producer code, run `docker compose up -d --build producer`.

## Dashboard
http://localhost:3000 shows the Grafana dashboard without a login: bots vs humans, a 3σ band, top wikis and pipeline
lag. On the first start the panels show an error until Spark has created its table, which can take a few minutes. The
3σ band needs 30 minutes of data.

The datasource and dashboard are loaded from `infra/grafana/`. To change the dashboard, edit the JSON file there;
changes can't be saved in the browser.

Grafana reads Postgres as `grafana_reader`, which can only run `SELECT`. To change its password,
edit `.env` and run `docker compose up -d` again. `GRAFANA_ADMIN_PASSWORD` only applies when the Grafana volume is new.

## Anomaly detection
`GET http://localhost:8081/api/v1/stats/anomalies?minutes=180&threshold=3.0`

Returns the minutes whose event count is at least `threshold` standard deviations away from the mean of
the previous 60 minutes, as `SPIKE` or `DROP`. Missing minutes count as zero. The newest 3 minutes are not
scored, and at least 30 of the previous 60 minutes must have recorded data, so there are no results for
the first 30 minutes after a long outage.

## Status
Work in progress.