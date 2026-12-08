# Manager node

**Role:** strict coordinator. It receives, stores, versions, registers models, orchestrates, evaluates with stored data, applies retention and serves dashboards. **It never trains, serves or runs a model** (decision A-02).

References: FR-07 … FR-14 in [docs/01_requirements.md](../../docs/01_requirements.md) · US-05 … US-08 in [docs/02_user_stories.md](../../docs/02_user_stories.md) · ADR-01 and ADR-02 in [docs/06_technical_decisions.md](../../docs/06_technical_decisions.md) · [docs/04_retention_policy.md](../../docs/04_retention_policy.md)

| Path | Content |
|---|---|
| `consumer/` | Kafka → dedup → batch Great Expectations → TimescaleDB; emits `mibel.window.ready` |
| `expectations/` | Great Expectations suites (data gates DG-G) |
| `src/mibel_manager/storage/` | Python package `mibel-manager`: SQL migrations (`sql/NNNN_*.sql`) and their migrator; later read-only roles, compression, continuous aggregates, wide views |
| `dataset/` | Parquet export + DVC |
| `registry/` | MLflow aliases, quality gate, promotion, rollback |
| `orchestration/` | Prefect flows and automations |
| `evaluation/` | Model-free metrics, internal baselines, Deepchecks, health states |
| `node_registry/` | Ingestor inventory and operating mode |
| `retention/` | `retention_flow` (dry-run by default) |
| `dashboards/` | `grafana/` and `superset/` definitions (versioned, no secrets) |
| `deploy/` | `docker-compose.yml`, K3s server configuration, Traefik |

## Run the services (development)
From `nodes/manager/deploy/`: `cp .env.example .env`, set the passwords, then `docker compose up -d`
(add `--profile dev` for kafka-ui). Everything listens on `127.0.0.1` only and Kafka has no authentication:
development only, Kafka security comes before any real ingestor connects (A-29).

| Service | Image | Local address |
|---|---|---|
| Kafka (KRaft, one node, 7-day retention) | `apache/kafka:4.4.0` | `localhost:9092` (containers: `kafka:19092`) |
| TimescaleDB Community (PostgreSQL 18) | `timescale/timescaledb:2.31.0-pg18` | `localhost:5432` |
| Prometheus (15-day retention) | `prom/prometheus:v3.16.0` | http://localhost:9090 |
| Grafana OSS | `grafana/grafana:13.2.6` | http://localhost:3000 |
| kafka-ui (`dev` profile only) | `kafbat/kafka-ui:v1.5.0` | http://localhost:8080 |

Status: **M1** (services in Docker Compose) of the streaming phase; see [docs/STATUS.md](../../docs/STATUS.md).
