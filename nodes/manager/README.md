# Manager node

**Role:** strict coordinator. It receives, stores, versions, registers models, orchestrates, evaluates with stored data, applies retention and serves dashboards. **It never trains, serves or runs a model** (decision A-02).

References: FR-07 … FR-14 in [docs/01_requirements.md](../../docs/01_requirements.md) · US-05 … US-08 in [docs/02_user_stories.md](../../docs/02_user_stories.md) · ADR-01 and ADR-02 in [docs/06_technical_decisions.md](../../docs/06_technical_decisions.md) · [docs/04_retention_policy.md](../../docs/04_retention_policy.md)

| Path | Content |
|---|---|
| `consumer/` | Kafka → dedup → batch Great Expectations → TimescaleDB; emits `mibel.window.ready` |
| `expectations/` | Great Expectations suites (data gates DG-G) |
| `src/mibel_manager/` | Python package `mibel-manager`: `cli.py` (`mibel-manager migrate` · `consume`), `settings.py`, `consumer/` (Kafka loop, metrics), `logs.py`, `storage/` (SQL migrations in `sql/NNNN_*.sql`, migrator, read-only roles; later compression, continuous aggregates, wide views) |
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
| Consumer (`mibel-manager consume`) | `mibel-manager:0.1.0`, built from [Dockerfile](Dockerfile) | http://localhost:9108/metrics |

## Create or update the database
From `nodes/manager/`, with the services up and the packages installed: first the shared wire contract,
always from the repository (`pip install -e ../../packages/mibel_common --config-settings editable_mode=compat`,
A-32), then `pip install -e ".[dev]"`:

```bash
mibel-manager migrate --status --env-file deploy/.env   # list applied and pending migrations, change nothing
mibel-manager migrate --env-file deploy/.env            # apply pending migrations, then ensure read-only roles
```

`migrate` applies the files of `src/mibel_manager/storage/sql/` in order (each one once, in its own
transaction) and creates or updates the read-only login role `guest` with the password of
`GUEST_DB_PASSWORD`. Connect as `guest` to `localhost:5432/mibel` (e.g. DBeaver) to query the data without
being able to change it. Changing that password in `.env` and running `migrate` again rotates it.

## Run the consumer
The Compose service `consumer` builds the image from the repository root (it needs `packages/mibel_common` and
`nodes/manager`; the root `.dockerignore` keeps `.env`, tests and virtual environments out) and starts once Kafka
and TimescaleDB are healthy. From `nodes/manager/deploy/`:

```bash
docker compose up -d --build consumer   # rebuild after a code change
docker compose logs -f consumer         # JSON lines: migrate step, one summary per poll, never payloads
curl -s http://localhost:9108/metrics | grep ^mibel_consumer
```

On start it applies pending migrations and ensures the read-only roles, then reads `mibel.raw.*` and `mibel.dlq`
as group `mibel-manager` and stores each message: batches in `ingest_batches` + `observations`, DLQ events in
`dlq_events`, and messages that break the contract (or that the database refuses) in `rejected_messages`. Offsets
are committed only after the database commit, and inserts ignore rows already stored, so a restart never loses or
duplicates data. While the database is down it waits and retries; `docker compose stop` ends it cleanly. Outside
Docker (stop the container first: same port and consumer group): `mibel-manager consume --env-file deploy/.env`,
which defaults to `localhost` for the database, Kafka and `/metrics`.

Tests: `pytest` from `nodes/manager/`. The integration tests need the TimescaleDB container; they create one
throwaway `mibel_test_*` database per test (and throwaway roles), drop them at the end, and are skipped when
the database is not reachable. The Kafka tests use throwaway `mibel_test.*` topics and need the Kafka container.

Status: **M1** (services), **M2** (schema, migrations, read-only roles) and **M3** (consumer) of the streaming phase done; see
[docs/STATUS.md](../../docs/STATUS.md).
