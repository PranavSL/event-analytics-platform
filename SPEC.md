# 6b: Anomaly endpoint and Grafana dashboard

## PR 1: GET /api/v1/stats/anomalies
- Params: minutes (default 180, 1..1440), threshold (default 3.0, 1.0..10.0)
- Source: wiki_stats_1m, read-only api_reader role
- Rolling z-score over the previous 60 one-minute windows, current minute excluded from baseline
- Missing minutes are zero-filled. Only minutes older than 3 minutes are scored.
- No verdict with fewer than 30 baseline points.
- Response: list of {minute, events, baselineMean, baselineStd, zScore, direction: SPIKE|DROP}
- Tests (Testcontainers, seeded data): one spike is found; a flat series returns nothing;
  a gap is treated as zero; the newest 3 minutes are never scored; too little history returns nothing.

## PR 2: Grafana
- Service in infra/docker-compose.yml, pinned image tag, port 3000
- Datasource and dashboard provisioned from files in infra/grafana/, no manual clicking needed
- Read-only DB role grafana_reader. Password from environment, not committed.
- Panels: events/min (bots vs humans), events/min with mean +/- 3 sigma band,
  top wikis (last hour), pipeline lag in seconds (green/yellow/red)
- Done when: `docker compose up -d` then http://localhost:3000 shows data without any setup.

# 6c-A: Full stack in compose
- Services: kafka, kafka-init (one-shot), postgres, producer, consumer, spark-job, api, grafana, kafka-ui
- Dev workflow still works: `docker compose up -d kafka postgres kafka-ui` + apps in IntelliJ
- Every long-running service has a healthcheck; dependents use service_healthy / service_completed_successfully
- Config via environment variables; .env.example committed, .env gitignored
- Done when, from a clean volume: `docker compose up -d --build` -> within 3 minutes
  `curl.exe localhost:8081/api/v1/pipeline/freshness` returns status OK and Grafana shows data
  with no manual step.