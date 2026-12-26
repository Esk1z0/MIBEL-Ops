# Project status

> Where the project stands, for the maintainer and for any agent starting a session. Read it first;
> update it in the same change whenever the state changes ([AGENTS.md](../AGENTS.md) §7). Work follows
> the incremental flow of [AGENTS.md](../AGENTS.md) §9: plan first, then one class at a time.

**Last updated:** 2026-12-26 · **Active branch:** `feat/manager-streaming`

## Now
- Ingestor merged into `main` (PR #1). The ingestor under systemd on the Pi waits until the manager can receive data.
- Starting the **manager node, streaming phase** (decisions A-28, A-29). Increments, each reviewed before the next:
  M1 Docker Compose (Kafka, TimescaleDB, Prometheus, Grafana, kafka-ui for development) ·
  M2 DB schema (observations, ingest_batches, dlq_events) · M3 consumer, class by class ·
  M4 Prometheus scraping + Grafana ingestion dashboard with lineage · M5 the Pi connected (after Kafka security).
- **M1 done:** [nodes/manager/deploy/docker-compose.yml](../nodes/manager/deploy/docker-compose.yml) runs on the desktop:
  all services up, TimescaleDB 2.31.0 with the `timescale` license, ~1.3 GB RAM with kafka-ui. The ingestor's Kafka
  sink was tested against it (2026-11-30, `once` in test mode): 20 of 21 jobs OK, 2,976 rows in 20 messages on
  `mibel.raw.<source>`, messages match `mibel.observations/1`, no token in the logs.
- **M2 done** (decisions A-31): `mibel-manager` package in [nodes/manager/src/](../nodes/manager/src/mibel_manager/),
  as built in [03_diagrams.md §4.2](03_diagrams.md#42-consumer) and [§6](03_diagrams.md#6-point-in-time-data-model-l4):
  `settings` (Compose `.env` variables and reader), `storage.migrations` (advisory lock, checksums, one transaction per
  migration), migration `0001_streaming_schema.sql` (hypertable `observations` with 7-day chunks, `ingest_batches`,
  `dlq_events`, group role `mibel_readonly`), `storage.roles` (login role `guest` from `GUEST_DB_PASSWORD`) and
  `cli` (`mibel-manager migrate [--status] [--env-file]`).
  - Applied to the real `mibel` database on the desktop (2026-12-08): `0001` applied, `guest` reads every table and
    cannot write.
  - Tests: 54 passing (ruff, `mypy --strict` clean); integration tests use one throwaway database (and throwaway
    roles) per test in the Compose TimescaleDB.
- **M3 done** (decisions A-32, A-33, A-34; as built in [03_diagrams.md §4.2](03_diagrams.md#42-consumer),
  [§6](03_diagrams.md#6-point-in-time-data-model-l4) and [§8.1](03_diagrams.md#81-manager-on-the-development-desktop-docker-compose)):
  `mibel-manager consume` stores every Kafka message in TimescaleDB, committing offsets after the DB commit.
  - Wire contract shared in [mibel_common.contracts.wire](../packages/mibel_common/README.md), used by the ingestor
    and the manager; ingestor messages byte-identical to before (golden files).
  - Manager: `KafkaSettings`, `MetricsSettings`, migration `0002_rejected_messages`, `StreamWriter`, `ConsumerMetrics`
    (`/metrics` :9108), JSON logs, `ConsumerRunner` (pauses and retries while the DB is down, clean stop on SIGTERM,
    lag from committed offsets every 60 s), container `mibel-manager:0.1.0` ([Dockerfile](../nodes/manager/Dockerfile),
    220 MB, non-root) as the Compose service `consumer`.
  - End-to-end on the desktop (2026-12-26, real `mibel` database): ingestor `once --mode test` with the Kafka sink,
    21/21 jobs OK, 3,270 rows sent, all stored (omie 1,167, open_meteo 1,080, esios 596, entsoe 288, aemet 88,
    redata 36, mibgas 15), 21 `ingest_batches`, 1 `dlq_events` (esios DG-E03, 84 rows), 0 `rejected_messages`.
    A second run stored its 103 new rows with 0 duplicates. Stop/restart: `docker compose stop` in 1 s, exit 0, no
    duplicates after restart, lag 0 on every partition. Consumer at rest: ~31 MB RAM.
  - Tests: manager 89, mibel_common 29, ingestor 116 (ruff, `mypy --strict` clean).
  - **The Pi needs `pip install --no-deps packages/mibel_common` in its venv after the next `git pull`.**
- **C4 architecture in review** (A-30, [AGENTS.md](../AGENTS.md) §10): [03_diagrams.md](03_diagrams.md) renumbered by zoom
  level, new L1 context, L2 containers and the **L3 of the ingestor as pilot**; skill `c4-plan`. From now on every plan
  starts with its C4 diagrams. The consumer L3 (§4.2) shows M2 and M3 as built.
- **Next: M4** — Prometheus scrapes `consumer:9108`, read-only role `grafana`, Grafana ingestion dashboard with lineage.

## Machines
| Role | Machine | Use now |
|---|---|---|
| Development | Desktop PC | Write and test everything first |
| Manager | Laptop | Second test of the manager, once it works on the desktop |
| Ingestor | Raspberry Pi 3B+ (aarch64, Python 3.14, 894 MB RAM) | Runs the ingestor; benchmarks done |

No hostnames, VPN addresses or personal data here ([AGENTS.md](../AGENTS.md) §3).

## Done
### Ingestor node (US-03, US-04 · [ADR-05](06_technical_decisions.md))
- Lightweight hexagonal node in [nodes/ingestor/](../nodes/ingestor/README.md): connector registry with 7 sources
  (OMIE, ESIOS, REData, Open-Meteo, MIBGAS, AEMET, ENTSO-E), one pipeline for live and backfill,
  edge data gates ([DG-E](quality/01_data_gates.md)), SQLite outbox (30 days / 1 GB), sinks kafka / jsonl / stdout / null,
  run modes pro / test / dev, Prometheus metrics and JSON logs.
- Code style guide applied ([AGENTS.md](../AGENTS.md) §8, A-27).
- Review fixes (branch `fix/ingestor-review`): token redaction in HTTP library logs, scheduler across DST
  and job crashes, ENTSO-E A03 tail filling, config validation, bounded HTTP waits, SQLite connections closed.
- Tests: 114 passing with `python -X dev -W error -m pytest` on Python 3.12 and 3.13; ruff and `mypy --strict` clean.
- Real runs: 21/21 jobs OK on desktop and Pi; ~120 s of CPU per day on the Pi (0.14 % of one core), 45–71 MB RSS.
- Test suite on the Pi (Python 3.14, `main` at the PR #1 merge, 2026-11-21): 114 passed with `-X dev -W error`.

## Next
In this order; each item starts with a plan to be confirmed ([AGENTS.md](../AGENTS.md) §9).

1. **Ingestor under systemd on the Pi**, so the manager has live data to test with (moved to M5, after Kafka security).
2. **Manager node skeleton + deployed services** (US-05, US-08): Kafka, Prometheus, Grafana and the other
   services the manager needs, to see the data in real time and its lineage. Tested first on the desktop,
   then on the laptop.
3. **Model functionality** (US-09 to US-11).
4. **Compute (processor) node.**

## Pending decisions
| Topic | Question | Where |
|---|---|---|
| DG-E12 intraday auction prices | IDA prices may use SIDC limits (±9999 €/MWh) instead of [−500, 4000]; a production threshold, needs the maintainer | [config/quality.yaml](../nodes/ingestor/config/quality.yaml), [data gates](quality/01_data_gates.md) |
| Kafka security | Authentication/TLS for Kafka; **required before the Pi connects** (A-29) | Before M5 |
| Kafka topics | Create `mibel.raw.<source>` and `mibel.dlq` explicitly (today auto-created; the first DLQ message waits up to 5 min, A-34) | M5 |
| Consumer memory limit | No limit in Compose yet; set it from laptop measurements (A-34) | Laptop test |

## Not verified yet
- Kafka sink (`confluent-kafka`) from the Pi (aarch64, Python 3.14); tested only on the desktop against the local broker.
- systemd unit of the ingestor on the Pi.
- ENTSO-E A03 filling with document types other than A11 flows.
- The manager on the laptop (M1–M3 only tested on the desktop).
- The manager image has no lock file: its dependencies are resolved at build time from `pyproject.toml` ranges.

## Test evidence
- Benchmarks and how to run them: [nodes/ingestor/benchmarks/README.md](../nodes/ingestor/benchmarks/README.md)
  (`run_suite.sh` packs a full manual test of a machine).
- Pi vs desktop summary: [ADR-05 §5.4](06_technical_decisions.md).
- Raw result files stay local (`benchmarks/results/` is ignored by git: they may hold market data).
