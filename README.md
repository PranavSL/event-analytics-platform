![CI](https://github.com/PranavSL/event-analytics-platform/actions/workflows/ci.yml/badge.svg)
# Real-Time Event Analytics Platform

Streams live Wikimedia edit events through Kafka into PostgreSQL, with aggregation and analytics on top.

## Architecture
Wikimedia SSE → Spring Boot producer → Kafka → Spring Boot consumer → PostgreSQL

## Run locally
    cd infra
    docker compose up -d

## Anomaly detection
`GET http://localhost:8081/api/v1/stats/anomalies?minutes=180&threshold=3.0`

Returns the minutes whose event count is at least `threshold` standard deviations away from the mean of
the previous 60 minutes, as `SPIKE` or `DROP`. Missing minutes count as zero. The newest 3 minutes are not
scored, and at least 30 of the previous 60 minutes must have recorded data, so there are no results for
the first 30 minutes after a long outage.

## Status
Work in progress.