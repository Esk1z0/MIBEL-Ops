# MIBEL-Ops — Architecture Diagrams (v0.4 · C4)

> Requirements: [01](01_requirements.md) · User stories: [02](02_user_stories.md) · Retention: [04](04_retention_policy.md) · Quality: [quality/](quality/README.md) · Data sources: [05](05_data_sources.md) · Decisions: [06](06_technical_decisions.md)
>
> Deployment according to **ADR-01 (accepted)**: Compose on the manager + K3s for compute. Models in **ONNX** (ADR-03). Horizon of **8 quarters** split into nowcast (h1–h4) and forecast (h5–h8) (ADR-04, accepted). Node liveness and failure recovery use native K3s mechanisms (ADR-02). All ADRs are in [06_technical_decisions.md](06_technical_decisions.md).

Contents
1. [How to read these diagrams](#1-how-to-read-these-diagrams)
2. [System context (L1)](#2-system-context-l1)
3. [Containers (L2)](#3-containers-l2)
4. [Components (L3)](#4-components-l3): [4.1 Ingestor](#41-ingestor) · [4.2 Consumer](#42-consumer)
5. [Contracts (L4)](#5-contracts-l4)
6. [Point-in-time data model (L4)](#6-point-in-time-data-model-l4)
7. [Deployment · Topology by role](#7-deployment--topology-by-role)
8. [Deployment · Per node](#8-deployment--per-node)
9. [Dynamic · Streaming data flow](#9-dynamic--streaming-data-flow)
10. [Dynamic · One 15-minute window](#10-dynamic--one-15-minute-window)
11. [Dynamic · Ingestor with the manager off](#11-dynamic--ingestor-with-the-manager-off)
12. [Dynamic · Drift and distributed retraining](#12-dynamic--drift-and-distributed-retraining)
13. [Dynamic · Node onboarding](#13-dynamic--node-onboarding)
14. [States · Operating modes](#14-states--operating-modes)
15. [States · Model lifecycle](#15-states--model-lifecycle)
16. [Domain · MIBEL markets over time](#16-domain--mibel-markets-over-time)
17. [Domain · Point-in-time features](#17-domain--point-in-time-features)
18. [Domain · Market logic](#18-domain--market-logic)
19. [Future evolution](#19-future-evolution)
20. [Repository structure](#20-repository-structure)

---

## 1. How to read these diagrams

The architecture follows the [C4 model](https://c4model.com): the same system drawn at several zoom levels, one question per diagram. Every agent plans its work on these diagrams before writing code and leaves them matching the code when it finishes ([AGENTS.md](../AGENTS.md) §9.1 and §10).

| Level | Question | Sections |
|---|---|---|
| **L1** · System context | What the system is, who uses it, which external systems it talks to | [2](#2-system-context-l1) |
| **L2** · Containers | Which runnable units and data stores exist, their technology and protocols | [3](#3-containers-l2) |
| **L3** · Components | How one container is organised inside | [4.1](#41-ingestor) ingestor · [4.2](#42-consumer) consumer · other manager and compute containers: drawn when they are planned |
| **L4** · Code | Data contracts and key classes only | [5](#5-contracts-l4), [6](#6-point-in-time-data-model-l4) |
| Deployment | Which container runs on which machine | [7](#7-deployment--topology-by-role), [8](#8-deployment--per-node) |
| Dynamic | How the parts collaborate at run time in one scenario | [9](#9-dynamic--streaming-data-flow) to [13](#13-dynamic--node-onboarding) |
| States · Domain | Life cycles, market rules and features | [14](#14-states--operating-modes) to [18](#18-domain--market-logic) |

**Notation**
- Boxes show **name**, *[type: technology]* and a one-line responsibility. Cylinders are data stores; double-edged boxes are message brokers.
- Arrows go one way and carry a verb; at L2 they also name the protocol and format.
- An element keeps the same name at every level, so it can be followed from L1 down to the code.
- Sections 2 to 4 use the C4 styles below; sections 5 to 20 come from earlier versions and are moved to these styles when they are next updated.

**Legend.** Every diagram copies the `classDef` block of this one.

```mermaid
flowchart LR
    classDef person fill:#08427b,stroke:#052e56,color:#fff
    classDef system fill:#1168bd,stroke:#0b4884,color:#fff
    classDef external fill:#8a8a8a,stroke:#6b6b6b,color:#fff
    classDef container fill:#438dd5,stroke:#2e6295,color:#fff
    classDef component fill:#85bbf0,stroke:#5d82a8,color:#000
    classDef planned fill:#ffffff,stroke:#438dd5,stroke-dasharray:6 4,color:#000
    classDef new fill:#d4edda,stroke:#28a745,stroke-width:3px,color:#000
    classDef changed fill:#fff3cd,stroke:#e0a800,stroke-width:3px,color:#000
    classDef removed fill:#f8d7da,stroke:#dc3545,stroke-width:3px,stroke-dasharray:6 4,color:#000
    P["Person<br/><i>[Person]</i>"]:::person
    S["MIBEL-Ops<br/><i>[Software system]</i>"]:::system
    E["External system<br/><i>[External]</i>"]:::external
    C["Container or component<br/><i>[Container: technology]</i><br/>built"]:::container
    K["Component<br/><i>[Component: module]</i><br/>built"]:::component
    PL["Planned<br/><i>designed, not built yet</i>"]:::planned
    subgraph PLAN["Only while a plan is under review (§10.3)"]
        N["New"]:::new
        CH["Changed"]:::changed
        R["Removed"]:::removed
    end
```

---

## 2. System context (L1)

```mermaid
flowchart LR
    classDef person fill:#08427b,stroke:#052e56,color:#fff
    classDef system fill:#1168bd,stroke:#0b4884,color:#fff
    classDef external fill:#8a8a8a,stroke:#6b6b6b,color:#fff
    classDef container fill:#438dd5,stroke:#2e6295,color:#fff
    classDef component fill:#85bbf0,stroke:#5d82a8,color:#000
    classDef planned fill:#ffffff,stroke:#438dd5,stroke-dasharray:6 4,color:#000
    classDef new fill:#d4edda,stroke:#28a745,stroke-width:3px,color:#000
    classDef changed fill:#fff3cd,stroke:#e0a800,stroke-width:3px,color:#000
    classDef removed fill:#f8d7da,stroke:#dc3545,stroke-width:3px,stroke-dasharray:6 4,color:#000
    DS["Data scientist<br/><i>[Person]</i><br/>Adds models to the arena and reviews their results"]:::person
    PE["Platform engineer<br/><i>[Person]</i><br/>Operates the nodes and the pipeline"]:::person
    TEAM["Team<br/><i>[Person]</i><br/>Reads forecasts, metrics and alerts"]:::person
    COL["Collaborator<br/><i>[Person]</i><br/>Contributes an ingestor or compute node"]:::person

    SYS["MIBEL-Ops<br/><i>[Software system]</i><br/>Captures Iberian electricity market data and forecasts<br/>the continuous intraday price every 15 minutes"]:::system

    OMIE["OMIE<br/><i>[External]</i><br/>Day-ahead, intraday auction and continuous prices"]:::external
    ESIOS["ESIOS · REE<br/><i>[External]</i><br/>Real-time demand, generation and PVPC"]:::external
    REDATA["REData · REE<br/><i>[External]</i><br/>Token-free fallback for ESIOS"]:::external
    ENTSOE["ENTSO-E Transparency<br/><i>[External]</i><br/>European context and cross-validation"]:::external
    METEO["Open-Meteo<br/><i>[External]</i><br/>Weather forecast"]:::external
    AEMET["AEMET OpenData<br/><i>[External]</i><br/>Spanish weather observations"]:::external
    MIBGAS["MIBGAS<br/><i>[External]</i><br/>Iberian gas price"]:::external

    DS -->|"adds and compares models"| SYS
    PE -->|"operates"| SYS
    COL -->|"contributes compute or ingestion"| SYS
    SYS -->|"shows forecasts, metrics and alerts"| TEAM
    SYS -->|"downloads market data · HTTPS"| OMIE & ESIOS & REDATA & ENTSOE
    SYS -->|"downloads weather and gas data · HTTPS"| METEO & AEMET & MIBGAS
```

---

## 3. Containers (L2)

**Two kinds of data travel here:** *market data* (prices, demand, weather; every value counts, kept for years) goes ingestor → Kafka → consumer → TimescaleDB; *health metrics* (jobs run, errors, latency; a lost sample does not matter, kept 15 days) are read by Prometheus from each node's `/metrics`. Grafana shows both. Split in two diagrams to keep them readable; TimescaleDB and the consumer appear in both. Built: the ingestor and its outbox, and the manager services deployed in increment M1 with Docker Compose (Kafka, TimescaleDB, Prometheus, Grafana, kafka-ui; [nodes/manager/deploy/](../nodes/manager/deploy/docker-compose.yml)). The database schema and its migrations were built in M2 (§4.2, §6), and the consumer container that runs them on start and stores every message in M3; Prometheus scraping of the consumer and the dashboards come in M4 ([STATUS](STATUS.md)).

### 3.1 Ingestion and observability

```mermaid
flowchart LR
    classDef person fill:#08427b,stroke:#052e56,color:#fff
    classDef system fill:#1168bd,stroke:#0b4884,color:#fff
    classDef external fill:#8a8a8a,stroke:#6b6b6b,color:#fff
    classDef container fill:#438dd5,stroke:#2e6295,color:#fff
    classDef component fill:#85bbf0,stroke:#5d82a8,color:#000
    classDef planned fill:#ffffff,stroke:#438dd5,stroke-dasharray:6 4,color:#000
    classDef new fill:#d4edda,stroke:#28a745,stroke-width:3px,color:#000
    classDef changed fill:#fff3cd,stroke:#e0a800,stroke-width:3px,color:#000
    classDef removed fill:#f8d7da,stroke:#dc3545,stroke-width:3px,stroke-dasharray:6 4,color:#000
    SRC["Market and weather sources<br/><i>[External]</i><br/>OMIE · ESIOS · REData · ENTSO-E<br/>Open-Meteo · AEMET · MIBGAS"]:::external
    TEAM["Team<br/><i>[Person]</i>"]:::person

    subgraph NI["Ingestor node · 1..N"]
        ING["Ingestor<br/><i>[Container: Python, systemd]</i><br/>Captures, validates (DG-E) and delivers<br/>curated observations with lineage<br/>zoom: §4.1"]:::container
        OUT[("Outbox<br/><i>[Container: SQLite]</i><br/>Undelivered batches ≤ 30 d / 1 GB,<br/>change detection, quarantine")]:::container
    end

    subgraph NM["Manager node"]
        KAF[["Kafka<br/><i>[Container: apache/kafka 4.4, KRaft]</i><br/>Topics mibel.raw.&lt;source&gt; and mibel.dlq"]]:::container
        CNS["Consumer<br/><i>[Container: Python 3.12, mibel-manager, Docker]</i><br/>Applies DB migrations on start; decodes,<br/>deduplicates and stores batches and DLQ events<br/>zoom: §4.2"]:::container
        DB[("TimescaleDB<br/><i>[Container: TimescaleDB 2.31, PostgreSQL 18]</i><br/>Point-in-time observations, lineage, DLQ events")]:::container
        PROM["Prometheus<br/><i>[Container: Prometheus 3.16]</i><br/>Health metrics of the nodes, 15 days;<br/>never market data"]:::container
        GRAF["Grafana<br/><i>[Container: Grafana OSS 13.2]</i><br/>Ingestion and lineage dashboards"]:::container
        SUP["Superset<br/><i>[Container]</i><br/>Data exploration dashboards"]:::planned
        KUI["kafka-ui<br/><i>[Container: kafbat/kafka-ui 1.5]</i><br/>Topic inspection, development only"]:::container
    end

    ING -->|"downloads · HTTPS: JSON, CSV, XML, XLSX"| SRC
    ING -->|"queues batches, remembers sent values · SQLite"| OUT
    ING -->|"sends market data<br/>(mibel.observations/1, mibel.dlq/1) · Kafka, JSON"| KAF
    PROM -->|"reads health metrics<br/>(jobs, errors, latency) · HTTP /metrics over the VPN"| ING
    PROM -.->|"reads health metrics<br/>(messages, rejections, lag) · HTTP /metrics, M4"| CNS
    CNS -->|"reads market data<br/>(mibel.raw.*, mibel.dlq) · Kafka, JSON"| KAF
    CNS -->|"stores market data and lineage,<br/>migrates the schema · SQL"| DB
    TEAM -.->|"queries read-only as guest · SQL"| DB
    GRAF -->|"shows health metrics · PromQL"| PROM
    GRAF -->|"shows market data and lineage · SQL"| DB
    SUP -->|"queries wide views · SQL"| DB
    KUI -->|"inspects topics · Kafka"| KAF
    TEAM -->|"views dashboards · HTTPS"| GRAF & SUP
```

### 3.2 Forecasting and models

```mermaid
flowchart LR
    classDef person fill:#08427b,stroke:#052e56,color:#fff
    classDef system fill:#1168bd,stroke:#0b4884,color:#fff
    classDef external fill:#8a8a8a,stroke:#6b6b6b,color:#fff
    classDef container fill:#438dd5,stroke:#2e6295,color:#fff
    classDef component fill:#85bbf0,stroke:#5d82a8,color:#000
    classDef planned fill:#ffffff,stroke:#438dd5,stroke-dasharray:6 4,color:#000
    classDef new fill:#d4edda,stroke:#28a745,stroke-width:3px,color:#000
    classDef changed fill:#fff3cd,stroke:#e0a800,stroke-width:3px,color:#000
    classDef removed fill:#f8d7da,stroke:#dc3545,stroke-width:3px,stroke-dasharray:6 4,color:#000
    subgraph NM["Manager node"]
        CNS["Consumer<br/><i>[Container: Python, mibel-manager]</i><br/>Detects complete windows"]:::planned
        DB[("TimescaleDB<br/><i>[Container: TimescaleDB 2.31, PostgreSQL 18]</i><br/>Point-in-time data and predictions")]:::container
        PF["Prefect<br/><i>[Container: Prefect + K8s worker]</i><br/>Orchestrates prediction, retraining<br/>and dataset export flows"]:::planned
        EVA["Evaluation<br/><i>[Container: Python, Deepchecks]</i><br/>Daily metrics, drift and health states"]:::planned
        RET["Retention<br/><i>[Container: Python]</i><br/>Purges by policy, dry-run by default"]:::planned
        MLF["MLflow<br/><i>[Container]</i><br/>Model registry, aliases and model cards"]:::planned
        DVC[("DVC remote<br/><i>[Container: Parquet files]</i><br/>Versioned training datasets")]:::planned
        K3S["K3s server + Traefik<br/><i>[Container: K3s]</i><br/>Schedules compute Jobs, routes and mirrors requests"]:::planned
    end

    subgraph NC["Compute node · 0..N"]
        SRV["Serving<br/><i>[Container: FastAPI, ONNX Runtime]</i><br/>Champion and challengers: features + inference"]:::planned
        TRN["Training Job<br/><i>[Container: Python, CPU or CUDA]</i><br/>Trains arena models, exports ONNX"]:::planned
    end

    CNS -->|"window.ready(t)"| PF
    PF -->|"POST /predict t · HTTP"| K3S
    K3S -->|"routes to champion, mirrors to challengers · HTTP"| SRV
    SRV -->|"reads point-in-time features, writes predictions · SQL"| DB
    SRV -->|"loads model by alias · HTTP"| MLF
    EVA -->|"reads predictions and ground truth · SQL"| DB
    EVA -->|"retrain_requested"| PF
    PF -->|"exports Parquet datasets · DVC"| DVC
    PF -->|"creates training Jobs · Kubernetes API"| K3S
    K3S -->|"runs"| TRN
    TRN -->|"pulls datasets · DVC"| DVC
    TRN -->|"registers model + model card · HTTP"| MLF
    RET -->|"purges by policy"| DB & MLF & DVC
```

---

## 4. Components (L3)

### 4.1 Ingestor

Zoom into the **Ingestor** container of [§3.1](#31-ingestion-and-observability). Built and in line with the code of [nodes/ingestor/](../nodes/ingestor/README.md) (ADR-05). `model` (data types and wire contract), `settings`, `logs` and `metrics` are used by almost every component and only appear where they talk to something outside the container.

```mermaid
flowchart TB
    classDef person fill:#08427b,stroke:#052e56,color:#fff
    classDef system fill:#1168bd,stroke:#0b4884,color:#fff
    classDef external fill:#8a8a8a,stroke:#6b6b6b,color:#fff
    classDef container fill:#438dd5,stroke:#2e6295,color:#fff
    classDef component fill:#85bbf0,stroke:#5d82a8,color:#000
    classDef planned fill:#ffffff,stroke:#438dd5,stroke-dasharray:6 4,color:#000
    classDef new fill:#d4edda,stroke:#28a745,stroke-width:3px,color:#000
    classDef changed fill:#fff3cd,stroke:#e0a800,stroke-width:3px,color:#000
    classDef removed fill:#f8d7da,stroke:#dc3545,stroke-width:3px,stroke-dasharray:6 4,color:#000
    CFG[("ingestor.yaml · quality.yaml<br/><i>[Config files: YAML]</i><br/>+ environment variables and secrets")]:::external
    SRC["Market and weather sources<br/><i>[External]</i>"]:::external
    OUT[("Outbox<br/><i>[Container: SQLite]</i>")]:::container
    KAF[["Kafka<br/><i>[Container]</i>"]]:::container
    PROM["Prometheus<br/><i>[Container]</i>"]:::container

    subgraph ING["Ingestor · [Container: Python, systemd]"]
        CLI["cli<br/><i>[Component: argparse]</i><br/>Commands run · once · backfill · check · sources"]:::component
        SET["settings<br/><i>[Component]</i><br/>Loads and validates the configuration"]:::component
        SVC["service<br/><i>[Component]</i><br/>Composition root: builds and wires every adapter"]:::component
        SCH["scheduler<br/><i>[Component: threads]</i><br/>Wall-clock cadences, thread pool,<br/>deliverer thread, housekeeping"]:::component
        PIP["pipeline<br/><i>[Component]</i><br/>One processing path for live and backfill"]:::component
        CON["connectors<br/><i>[Component: registry + 7 adapters]</i><br/>requests → download → parse, one per source"]:::component
        HTTP["http<br/><i>[Component: requests]</i><br/>Bounded retries, rate limit, secret redaction"]:::component
        GAT["gates<br/><i>[Component]</i><br/>Edge data gates DG-E compiled from YAML"]:::component
        STO["store<br/><i>[Component: sqlite3]</i><br/>Outbox, change detection, quarantine,<br/>capacities, backfill progress"]:::component
        SNK["sinks<br/><i>[Component]</i><br/>kafka · jsonl · stdout · null"]:::component
        WIRE["mibel_common.contracts<br/><i>[Component: shared package, stdlib only]</i><br/>Encodes and decodes mibel.observations/1<br/>and mibel.dlq/1; same code as the consumer"]:::component
        MET["metrics<br/><i>[Component: prometheus_client]</i><br/>Counters, gauges, histograms"]:::component
    end

    CLI -->|"loads"| SET
    SET -->|"reads"| CFG
    CLI -->|"builds and runs"| SVC
    CLI -->|"starts the /metrics server (run only)"| MET
    SVC -->|"run: starts"| SCH
    SVC -->|"once and backfill: runs jobs"| PIP
    SCH -->|"runs due jobs in the pool"| PIP
    SCH -->|"fetches due messages, marks delivered or failed, purges"| STO
    SCH -->|"delivers batches"| SNK
    PIP -->|"requests, downloads, parses"| CON
    CON -->|"GET"| HTTP
    HTTP -->|"downloads · HTTPS"| SRC
    PIP -->|"evaluates observations"| GAT
    PIP -->|"filters changed values, enqueues batches,<br/>quarantines rejections"| STO
    STO -->|"reads and writes · SQL"| OUT
    SNK -->|"produces · Kafka, JSON"| KAF
    PIP -->|"encodes batches and DLQ messages"| WIRE
    PROM -->|"scrapes · HTTP"| MET
```

| Component | Code | Read also |
|---|---|---|
| cli | [cli.py](../nodes/ingestor/src/mibel_ingestor/cli.py) | [README · Run modes](../nodes/ingestor/README.md) |
| settings | [settings.py](../nodes/ingestor/src/mibel_ingestor/settings.py) | [ingestor.yaml](../nodes/ingestor/config/ingestor.yaml) |
| service | [service.py](../nodes/ingestor/src/mibel_ingestor/service.py) | ADR-05 §5.2 |
| scheduler | [scheduler.py](../nodes/ingestor/src/mibel_ingestor/scheduler.py) | [§11](#11-dynamic--ingestor-with-the-manager-off) |
| pipeline | [pipeline.py](../nodes/ingestor/src/mibel_ingestor/pipeline.py) | [§9](#9-dynamic--streaming-data-flow) |
| connectors | [connectors/](../nodes/ingestor/src/mibel_ingestor/connectors/) (`base.py` + one module per source) | [05_data_sources.md](05_data_sources.md) |
| http | [http.py](../nodes/ingestor/src/mibel_ingestor/http.py) | AGENTS.md §3 |
| gates | [gates.py](../nodes/ingestor/src/mibel_ingestor/gates.py) | [quality.yaml](../nodes/ingestor/config/quality.yaml), [data gates](quality/01_data_gates.md) |
| store | [store.py](../nodes/ingestor/src/mibel_ingestor/store.py) | NFR-03, ADR-05 |
| sinks | [sinks.py](../nodes/ingestor/src/mibel_ingestor/sinks.py) | [§5 Contracts](#5-contracts-l4) |
| metrics | [metrics.py](../nodes/ingestor/src/mibel_ingestor/metrics.py) | ADR-05 |
| model *(shared types)* | [model.py](../nodes/ingestor/src/mibel_ingestor/model.py) | `Observation`, `Window`…; the wire contract moved to `mibel_common.contracts` in M3 (A-32) |
| mibel_common.contracts | [wire.py](../packages/mibel_common/mibel_common/contracts/wire.py) | ADR-05 §5.3, A-32; byte-identical to the former encoder (golden test) |

### 4.2 Consumer

**Built in M2 (storage) and M3 (consumer loop and container).** Zoom into the **Consumer** container of [§3.1](#31-ingestion-and-observability), package `mibel-manager` in `nodes/manager/src/mibel_manager/` (A-29). M2 built what creates the database: settings, migrations and read-only roles, runnable by hand with `mibel-manager migrate`. M3 added `mibel-manager consume`, the command of the container: on start it runs the same migration step, then reads the Kafka topics and stores every message in TimescaleDB, committing Kafka offsets only after the database commit (A-31, A-33, A-34).

```mermaid
flowchart TB
    classDef person fill:#08427b,stroke:#052e56,color:#fff
    classDef system fill:#1168bd,stroke:#0b4884,color:#fff
    classDef external fill:#8a8a8a,stroke:#6b6b6b,color:#fff
    classDef container fill:#438dd5,stroke:#2e6295,color:#fff
    classDef component fill:#85bbf0,stroke:#5d82a8,color:#000
    classDef planned fill:#ffffff,stroke:#438dd5,stroke-dasharray:6 4,color:#000
    classDef new fill:#d4edda,stroke:#28a745,stroke-width:3px,color:#000
    classDef changed fill:#fff3cd,stroke:#e0a800,stroke-width:3px,color:#000
    classDef removed fill:#f8d7da,stroke:#dc3545,stroke-width:3px,stroke-dasharray:6 4,color:#000
    ENV[(".env · environment<br/><i>[Config: POSTGRES_*, GUEST_DB_PASSWORD, KAFKA_*]</i><br/>Connection, topics and role passwords")]:::external
    DB[("TimescaleDB<br/><i>[Container: TimescaleDB 2.31, PostgreSQL 18]</i>")]:::container
    KAF[["Kafka<br/><i>[Container]</i><br/>mibel.raw.&lt;source&gt; · mibel.dlq"]]:::container

    subgraph CNS["Consumer · [Container: Python, mibel-manager]"]
        CLI["cli<br/><i>[Component: argparse]</i><br/>mibel-manager migrate [--status] [--env-file]<br/>· consume [--env-file]"]:::component
        SET["settings<br/><i>[Component]</i><br/>DatabaseSettings, KafkaSettings, MetricsSettings<br/>and .env reader, passwords never logged"]:::component
        MGR["storage.migrations<br/><i>[Component: psycopg 3]</i><br/>Migrator: discovers, checks and applies<br/>migrations in order, one transaction each"]:::component
        SQL[("storage/sql<br/><i>[Component: SQL files]</i><br/>0001_streaming_schema.sql<br/>0002_rejected_messages.sql")]:::component
        ROL["storage.roles<br/><i>[Component: psycopg 3]</i><br/>Ensures read-only login roles (guest;<br/>grafana in M4) with passwords from the env"]:::component
        RUN["consumer.runner<br/><i>[Component: confluent-kafka]</i><br/>Poll loop: decode → store → commit offsets;<br/>retries while the DB is down; stops on SIGTERM"]:::component
        WIRE["mibel_common.contracts<br/><i>[Component: shared package, stdlib only]</i><br/>Encodes and decodes mibel.observations/1<br/>and mibel.dlq/1; same code as the ingestor"]:::component
        MTR["consumer.metrics<br/><i>[Component: prometheus_client]</i><br/>/metrics: messages, rows, duplicates,<br/>rejections, lag"]:::component
        LOG["logs<br/><i>[Component: logging]</i><br/>JSON lines on stdout, never payloads"]:::component
        WRI["storage.writer<br/><i>[Component: psycopg 3]</i><br/>StreamWriter: one transaction per message,<br/>INSERT … ON CONFLICT DO NOTHING"]:::component
    end

    CLI -->|"loads"| SET
    SET -->|"reads"| ENV
    CLI -->|"migrate: runs or reports"| MGR
    CLI -->|"migrate: after migrations"| ROL
    MGR -->|"reads files, checks order and checksums"| SQL
    MGR -->|"advisory lock, applies pending,<br/>records in schema_migrations · SQL"| DB
    ROL -->|"CREATE/ALTER ROLE, grants SELECT · SQL"| DB
    CLI -->|"consume: migrate step, then starts"| RUN
    RUN -->|"polls, commits offsets · Kafka"| KAF
    RUN -->|"decodes each message"| WIRE
    RUN -->|"counts"| MTR
    RUN -->|"logs a summary per poll"| LOG
    RUN -->|"stores decoded or rejected messages"| WRI
    WRI -->|"inserts ingest_batches + observations,<br/>dlq_events, rejected_messages · SQL"| DB
```

| Component | Code | Responsibility |
|---|---|---|
| cli | `mibel_manager/cli.py` | Entry point `mibel-manager`; `migrate --status` lists applied and pending migrations without changing anything; `consume` logs JSON, runs the migrate step, then the consumer until SIGTERM; `--env-file` reads a Compose `.env` (the process environment wins); exit 1 on any failed step |
| settings | `mibel_manager/settings.py` | `DatabaseSettings` from `POSTGRES_HOST/PORT/DB/USER/PASSWORD` (same names as the Compose `.env`), `KafkaSettings` (`KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_GROUP_ID`, `KAFKA_TOPIC_PATTERN`, `KAFKA_DLQ_TOPIC`), `MetricsSettings` (`METRICS_HOST`, `METRICS_PORT`), `read_env_file`, `read_secret` (refuses empty values and placeholders) |
| storage.migrations | `mibel_manager/storage/migrations.py` | `Migration`, `discover_migrations` (a missing directory is an error), `Migrator` (`status`, `apply_pending`), `MigrationError` |
| storage/sql | `mibel_manager/storage/sql/NNNN_<name>.sql` | Forward-only migrations, shipped as package data; an applied file must never change (checksum). `0001` creates the schema of §6 and the group role `mibel_readonly` (no login, `SELECT` only); `0002` adds `rejected_messages` |
| storage.roles | `mibel_manager/storage/roles.py` | `ensure_readonly_roles`: creates or updates login roles (`guest` from `GUEST_DB_PASSWORD`) that are members of `mibel_readonly`, without other powers; passwords come only from the environment, never from SQL files |
| consumer.runner | `mibel_manager/consumer/runner.py` | `ConsumerRunner`: subscribes to `^mibel\.raw\..*` and `mibel.dlq`, polls up to 100 messages (1 s), stores them, then commits their offsets synchronously (at-least-once delivery + idempotent inserts = each row stored once); pauses its partitions and retries with backoff while the DB is unreachable; finishes the current poll and commits on SIGTERM; every 60 s sets the lag from the committed offsets (A-33, A-34) |
| mibel_common.contracts | `packages/mibel_common/mibel_common/contracts/wire.py` | Shared with the ingestor (A-32): `BatchMessage`, `DlqMessage`, `ObservationRow`, `encode_batch`/`encode_dlq`, `decode_message(value) -> BatchMessage \| DlqMessage`, `ContractError(reason)`. A failing row rejects the whole message. Pure functions, stdlib only |
| consumer.metrics | `mibel_manager/consumer/metrics.py` | `ConsumerMetrics`: `mibel_consumer_messages_total{kind}`, `_observation_rows_total{source,outcome}`, `_rejected_messages_total{topic}`, `_database_errors_total`, `_lag_messages{topic,partition}`, `_last_commit_timestamp_seconds`, served on `/metrics` :9108 (scraped from M4) |
| logs | `mibel_manager/logs.py` | `configure_logging`: one JSON object per line on stdout (`docker logs`); positions and reasons only, never message payloads (A-33) |
| storage.writer | `mibel_manager/storage/writer.py` | `StreamWriter`: `store_batch` (ingest_batches row + observation rows, one transaction), `store_dlq`, `store_rejected` (raw message that could not be decoded) |

**Run-time flow** (one run of `mibel-manager migrate`, by hand since M2 and on container start from M3):

```mermaid
sequenceDiagram
    participant U as Maintainer / container start
    participant C as cli
    participant M as Migrator
    participant R as roles
    participant D as TimescaleDB
    U->>C: mibel-manager migrate
    C->>M: apply_pending()
    M->>M: discover NNNN_*.sql, refuse gaps or duplicates
    M->>D: pg_advisory_lock (one migrator at a time)
    M->>D: create schema_migrations if missing, read applied versions
    M->>M: compare checksums of applied files (edited file → MigrationError)
    loop each pending migration, in order
        M->>D: BEGIN · run SQL · INSERT schema_migrations · COMMIT
    end
    M->>D: pg_advisory_unlock
    C->>R: ensure_readonly_roles()
    R->>D: BEGIN · CREATE ROLE guest if missing · ALTER ROLE guest LOGIN PASSWORD … · GRANT mibel_readonly · COMMIT
    C-->>U: exit 0 (or 1 with the failing step)
```

**Run-time flow** (one poll of `mibel-manager consume`; the container runs it on start):

```mermaid
sequenceDiagram
    participant K as Kafka
    participant R as ConsumerRunner
    participant X as contracts
    participant W as StreamWriter
    participant D as TimescaleDB
    Note over R: on start: migrate step (§4.2 above), then subscribe<br/>^mibel\.raw\..* and mibel.dlq, group mibel-manager
    loop until SIGTERM
        R->>K: consume(up to N messages, timeout)
        loop each message, in order
            R->>X: decode_message(value)
            alt mibel.observations/1
                X-->>R: BatchMessage
                R->>W: store_batch()
                W->>D: BEGIN · INSERT ingest_batches · INSERT observations … ON CONFLICT DO NOTHING · COMMIT
            else mibel.dlq/1
                X-->>R: DlqMessage
                R->>W: store_dlq()
                W->>D: INSERT dlq_events ON CONFLICT DO NOTHING
            else not a valid contract
                X-->>R: ContractError(reason)
                R->>W: store_rejected(topic, partition, offset, reason, raw)
                W->>D: INSERT rejected_messages
            end
        end
        R->>K: commit offsets of the stored messages
    end
    Note over R,D: DB unreachable → pause partitions, keep polling (stay in the group),<br/>reconnect with backoff 1 → 30 s, retry the same message; no commit meanwhile (A-33)<br/>DB refuses one message → rejected_messages with its SQLSTATE
    Note over R,K: every 60 s: lag = high watermark − committed offset, per partition → /metrics
```

---

## 5. Contracts (L4)

```mermaid
classDiagram
    direction LR
    class Observation {
        +str message_id
        +str contract_version
        +str source
        +str ingestor_id
        +str variable
        +str node
        +datetime event_time
        +datetime available_at
        +float value
        +str unit
    }
    class ForecastObservation {
        +datetime issued_at
        +int lead_minutes
    }
    class FeatureVector {
        +str features_version
        +datetime as_of
        +datetime target_quarter
        +int horizon
        +float price_day_ahead
        +float price_ida_last
        +float price_continuous_d1
        +float renewable_deviation_mw
        +float thermal_gap_mw
        +float exchange_france_mw
        +float gas_price
        +float quarter_sin
        +float quarter_cos
        +float dow_sin
        +float dow_cos
        +bool holiday
        +dict weather_by_node
    }
    class PredictionBatch {
        +datetime as_of
        +str model_name
        +int model_version
        +str alias
        +str compute_node
        +list~float~ prices_eur_mwh
        +float latency_ms
        +bool low_confidence
    }
    class SkippedWindow {
        +datetime as_of
        +str model_name
        +str segment
        +str reason
    }
    class NodeRegistration {
        +str node_id
        +str role
        +dict capabilities
        +list~str~ sources
        +str provider
    }
    class ArenaModel {
        <<interface>>
        +train(dataset)
        +evaluate(dataset) Metrics
        +export_onnx(path)
    }
    Observation <|-- ForecastObservation
    PredictionBatch ..> FeatureVector : uses
    ArenaModel <|.. RandomForestModel
    ArenaModel <|.. LightGBMModel
    ArenaModel <|.. XGBoostModel
    ArenaModel <|.. MLPModel
    ArenaModel <|.. LSTMModel
```

---

## 6. Point-in-time data model (L4)

```mermaid
erDiagram
    OBSERVATIONS {
        text id PK "row id from the wire contract"
        timestamptz event_time PK "hypertable time column"
        text source
        text variable
        text node
        timestamptz available_at "NOT NULL, point-in-time"
        float value
        text unit
        text batch_id FK
        timestamptz ingested_at "stored at, for latency"
    }
    INGEST_BATCHES {
        text batch_id PK
        text contract
        text ingestor
        text source
        text dataset
        text nature
        text mode
        timestamptz created_at
        timestamptz received_at
        int row_count
        jsonb lineage
    }
    DLQ_EVENTS {
        bigint dlq_id PK
        text ingestor UK
        text source UK
        text dataset UK
        text rule UK
        timestamptz created_at UK
        text reason
        int rejected_count
        jsonb samples
        timestamptz received_at
    }
    REJECTED_MESSAGES {
        bigint rejected_id PK
        text topic UK
        int kafka_partition UK
        bigint kafka_offset UK
        text reason
        bytea payload "first 64 KiB of the message"
        int payload_size "full length"
        timestamptz received_at
    }
    SCHEMA_MIGRATIONS {
        int version PK
        text name
        text checksum
        timestamptz applied_at
    }
    PREDICTIONS {
        timestamptz as_of PK
        timestamptz target_quarter PK
        text model_name PK
        int model_version
        int horizon
        text alias
        text compute_node
        float predicted_eur_mwh
        float latency_ms
    }
    SKIPPED_WINDOWS {
        timestamptz as_of PK
        text model_name PK
        text segment PK
        text reason
    }
    MODEL_EVAL_DAILY {
        date day PK
        text model_name PK
        int horizon PK
        float mae
        float rmae_da
        float bias
        float coverage
        text health_state
    }
    NODES {
        text node_id PK
        text role
        jsonb capabilities
        timestamptz last_seen
    }
    SOURCES {
        text source PK
        text contract_version
        jsonb variables
    }

    SOURCES ||--o{ OBSERVATIONS : "defines"
    INGEST_BATCHES ||--o{ OBSERVATIONS : "lineage of"

    NODES ||--o{ PREDICTIONS : "generates"
    PREDICTIONS }o--|| MODEL_EVAL_DAILY : "summarised in"
    OBSERVATIONS ||--o{ MODEL_EVAL_DAILY : "ground truth (continuous price)"
```

**Built in M2** (migration [`0001_streaming_schema.sql`](../nodes/manager/src/mibel_manager/storage/sql/0001_streaming_schema.sql), A-31): `OBSERVATIONS` (hypertable on `event_time`, 7-day chunks, key = wire-contract `id` + `event_time` so a resent batch is ignored with `ON CONFLICT DO NOTHING`; forecasts are observations whose `available_at` is the issue time), `INGEST_BATCHES` (lineage of each `mibel.observations/1` batch), `DLQ_EVENTS` (`mibel.dlq/1` messages) and `SCHEMA_MIGRATIONS`. Read access through the group role `mibel_readonly`. The other tables (`SOURCES`, `PREDICTIONS`, `SKIPPED_WINDOWS`, `MODEL_EVAL_DAILY`, `NODES`) are still designs for later increments.

**Built in M3** (migration [`0002_rejected_messages.sql`](../nodes/manager/src/mibel_manager/storage/sql/0002_rejected_messages.sql), A-33): `REJECTED_MESSAGES`, Kafka messages the consumer cannot decode as `mibel.observations/1` or `mibel.dlq/1` (bad JSON, unknown contract, wrong row shape) or that the database refuses (reason = SQLSTATE), kept with their position, reason and the first bytes of the value so they are visible and the consumer can move on; unique on (topic, partition, offset).

> The **long format** (`source, variable, node`) means a new ingestor with new sources needs no migrations; registering the source in `SOURCES` is enough. Wide views are created for Superset.

---

## 7. Deployment · Topology by role

```mermaid
flowchart LR
    subgraph ING["Ingestors · 1..N (different sources)"]
        I1["Pi 3B+<br/>ESIOS · OMIE · Weather · Gas"]
        I2["Future: ENTSO-E / satellite"]
        I3["Future: AEMET"]
    end
    subgraph MAN["Manager · 1 · strict coordinator"]
        M["Laptop<br/>data · registry · orchestration · evaluation"]
    end
    subgraph CMP["Compute · 0..N"]
        C1["Desktop<br/>RTX 5060 Ti"]
        C2["Friend's PC"]
        C3["VM from any<br/>provider"]
    end
    I1 & I2 & I3 -->|"mibel.raw.&lt;source&gt;"| M
    M -->|"window.ready · Jobs"| C1 & C2 & C3
    C1 & C2 & C3 -->|"predictions · models"| M
```

---

## 8. Deployment · Per node

```mermaid
flowchart TB
    subgraph VPN["Tailscale / WireGuard VPN"]
        subgraph NI["Ingestor · systemd, no Docker"]
            CON["Connector registry<br/>(one per source)"] --> EV["Edge gates DG-E"] --> BUF[("SQLite outbox<br/>undelivered only, ≤ 30 d")] --> PRD["Sink: Kafka"]
        end

        subgraph NG["Manager · Docker Compose + K3s server (taint)"]
            KAF[["Kafka KRaft"]]
            CNS["Consumer<br/>dedup + GE"]
            DB[("TimescaleDB<br/>point-in-time")]
            WR["window.ready<br/>detector"]
            PF["Prefect<br/>+ K8s worker"]
            MLF["MLflow"]
            DVC[("DVC remote")]
            EVA["Evaluation + Deepchecks<br/>(model-free)"]
            RET["Retention"]
            OBS["Grafana · Superset"]
            K3S{{"K3s server<br/>+ Traefik"}}
        end

        subgraph NC["Compute · K3s agent (role=compute)"]
            CH["Champion<br/>FastAPI: features + inference"]
            CL["Challengers<br/>FastAPI"]
            JOB["Training Jobs"]
        end
    end

    PRD --> KAF --> CNS --> DB
    CNS --> WR --> PF
    PF -->|"POST /predict t"| K3S
    K3S --> CH
    K3S -. "mirroring" .-> CL
    CH & CL -->|"read PIT features"| DB
    CH & CL -->|"write predictions"| DB
    CH & CL -->|"model by alias"| MLF
    DB --> EVA -->|"retrain_requested"| PF
    PF -->|"creates Jobs"| K3S --> JOB
    JOB <--> DVC
    JOB --> MLF
    OBS --> DB
    RET --> DB & MLF & DVC
```

### 8.1 Manager on the development desktop (Docker Compose)

**Built in M1 and M3:** the consumer runs in the Compose file as a container built from the repository (A-34). Everything listens on `127.0.0.1` only; containers talk over the Compose network. `kafka-ui` only runs with `--profile dev`.

```mermaid
flowchart LR
    classDef person fill:#08427b,stroke:#052e56,color:#fff
    classDef external fill:#8a8a8a,stroke:#6b6b6b,color:#fff
    classDef container fill:#438dd5,stroke:#2e6295,color:#fff
    classDef component fill:#85bbf0,stroke:#5d82a8,color:#000
    classDef planned fill:#ffffff,stroke:#438dd5,stroke-dasharray:6 4,color:#000
    classDef new fill:#d4edda,stroke:#28a745,stroke-width:3px,color:#000
    classDef changed fill:#fff3cd,stroke:#e0a800,stroke-width:3px,color:#000
    ING["Ingestor (on the host or the Pi)<br/><i>[Container: Python, systemd]</i>"]:::container
    DEV["Maintainer tools<br/><i>[DBeaver, browser, mibel-manager CLI]</i>"]:::person

    subgraph HOST["Desktop · Docker Compose (nodes/manager/deploy)"]
        KAF[["kafka<br/><i>[apache/kafka 4.4]</i><br/>127.0.0.1:9092 · kafka:19092<br/>volume kafka-data"]]:::container
        CNS["consumer<br/><i>[image mibel-manager:0.1.0, python 3.12-slim, non-root]</i><br/>mibel-manager consume · /metrics 127.0.0.1:9108<br/>restart unless-stopped"]:::container
        DB[("timescaledb<br/><i>[timescale 2.31, PG 18]</i><br/>127.0.0.1:5432<br/>volume timescaledb-data")]:::container
        PROM["prometheus<br/><i>[3.16]</i> 127.0.0.1:9090"]:::container
        GRAF["grafana<br/><i>[13.2]</i> 127.0.0.1:3000"]:::container
        KUI["kafka-ui (profile dev)<br/>127.0.0.1:8080"]:::container
    end

    ING -->|"sends market data · Kafka :9092"| KAF
    CNS -->|"reads market data · kafka:19092"| KAF
    CNS -->|"migrates, stores · timescaledb:5432"| DB
    PROM -.->|"reads health metrics (M4) · consumer:9108"| CNS
    GRAF -->|"shows data · SQL"| DB
    GRAF -->|"shows metrics · PromQL"| PROM
    KUI -->|"inspects topics"| KAF
    DEV -->|"queries as guest · 127.0.0.1:5432"| DB
    DEV -.->|"checks /metrics · 127.0.0.1:9108"| CNS
```

Build and start: `docker compose up -d --build` from `nodes/manager/deploy/`, with the repository root as build context (the image needs `packages/mibel_common` and `nodes/manager`); a root `.dockerignore` keeps `.env`, data, virtual environments and Git out of the image (A-32).

---

## 9. Dynamic · Streaming data flow

```mermaid
flowchart LR
    A["APIs"] --> B["Ingestor<br/>validates"]
    B -- "invalid" --> Q[["quarantine<br/>+ mibel.dlq"]]
    B -- "valid" --> C[["mibel.raw.&lt;source&gt;"]]
    C --> D["Manager<br/>dedup + GE"] --> E[("TimescaleDB<br/>event_time + available_at")]
    D --> W{{"window t<br/>complete?"}}
    W -- "yes / timeout" --> R[["window.ready(t)"]]
    R --> P["Compute: Champion + Challengers<br/>PIT features → t+1…t+H"]
    E --> P
    P --> F[("predictions")]
    E --> G["Parquet + DVC"] --> T["Compute: training"] --> M[("MLflow")]
    M --> P
    F --> V["Manager: daily evaluation<br/>+ drift (model-free)"]
    E --> V
    V -- "retrain_requested" --> T
    F --> O["Dashboards"]
```

---

## 10. Dynamic · One 15-minute window

```mermaid
sequenceDiagram
    autonumber
    participant I as Ingestor
    participant K as Kafka
    participant C as Consumer (manager)
    participant DB as TimescaleDB
    participant PF as Prefect
    participant T as Traefik
    participant CH as Champion (compute)
    participant CL as Challenger (compute)

    Note over I: t = 10:15
    I->>I: capture ESIOS · OMIE · Weather (validated)
    I->>K: mibel.raw.esios / omie / openmeteo
    K->>C: consume
    C->>DB: upsert (available_at = reception)
    C->>C: minimum data for t?
    C->>PF: window.ready(t, missing sources)
    alt operational mode
        PF->>T: POST /predict {t}
        par
            T->>CH: request
            CH->>DB: features with available_at ≤ t
            CH->>CH: check data gates DG-P01…DG-P06 per segment
            alt enough data
                CH->>DB: 8 predictions (alias champion)
            else not enough data
                CH->>DB: record "no prediction" + reason
            end
        and
            T-)CL: mirrored copy
            CL->>DB: 8 predictions (alias challenger-x)
        end
    else collection only
        PF->>DB: record window without prediction
    end
```

---

## 11. Dynamic · Ingestor with the manager off

```mermaid
sequenceDiagram
    autonumber
    participant I as Ingestor
    participant B as SQLite buffer
    participant K as Kafka (manager)

    loop every 15 min while the laptop is off
        I->>I: capture + validate
        I->>B: store (deterministic id)
        I-xK: send fails
    end
    Note over B: undelivered only: up to 30 days / 1 GB (ADR-05)
    K-->>I: the manager comes back
    I->>K: resend in order (in batches)
    K-->>I: ack
    I->>B: delete delivered messages
    Note over K: Gaps longer than the buffer life are<br/>recovered with backfill from the sources.<br/>No predictions for that period.
```

---

## 12. Dynamic · Drift and distributed retraining

Queue mechanism details in ADR-02 ([06_technical_decisions.md](06_technical_decisions.md)).

```mermaid
sequenceDiagram
    autonumber
    participant EV as Evaluation (manager)
    participant PF as Prefect
    participant K8 as K3s
    participant GPU as GPU compute
    participant CPU as CPU compute
    participant ML as MLflow

    EV->>EV: daily: MAE / rMAE_DA per horizon + PSI<br/>(stored data and predictions only)
    alt degraded or critical and outside cooldown
        EV->>PF: retrain_requested
        PF->>PF: pending order? → deduplicate
        PF->>K8: neural Job (gpu=true) + trees Job
        alt nodes available
            par
                K8->>GPU: neural
                GPU->>ML: register + model card
            and
                K8->>CPU: trees
                CPU->>ML: register + model card
            end
            PF->>ML: quality gate → challenger-*
            opt Champion critical and valid candidate
                PF->>ML: emergency promotion
                PF->>K8: rolling update
            end
        else 0 nodes
            Note over K8: Jobs Pending = queue
        end
    end
```

---

## 13. Dynamic · Node onboarding

```mermaid
sequenceDiagram
    autonumber
    actor U as Collaborator
    participant N as New node
    participant TS as Tailscale
    participant G as Manager
    participant K as K3s server

    U->>N: join-node.sh --role compute | ingestor
    N->>TS: join the VPN
    N->>N: detect CPU / RAM / GPU
    alt compute
        N->>K: k3s agent (role=compute, gpu=…)
        loop every 10 s (native K3s)
            N->>K: renew Lease
        end
        K-->>G: node state via kube-state-metrics → Prometheus
    else ingestor
        N->>N: venv + pip install mibel-common[ingestor]<br/>+ systemd service with its connectors
        N->>G: NodeRegistration (sources it provides)
        loop every 15 min
            N->>G: data (data arrival is the liveness signal)
        end
    end
    G->>G: recompute operating mode
```

---

## 14. States · Operating modes

```mermaid
stateDiagram-v2
    [*] --> CollectionOnly
    CollectionOnly --> Operational: ≥1 compute node with Champion
    Operational --> CollectionOnly: 0 compute nodes
    Operational --> Degraded: a source or ingestor fails
    Degraded --> Operational: recovered
    CollectionOnly --> ManagerOff: laptop off
    Operational --> ManagerOff: laptop off
    ManagerOff --> CollectionOnly: laptop on (buffers resent)
    note right of ManagerOff
        only ingestors work:
        capture + local buffer
    end note
```

---

## 15. States · Model lifecycle

```mermaid
stateDiagram-v2
    [*] --> Trained
    Trained --> Rejected: fails the gate
    Trained --> Challenger: passes → challenger-x
    Challenger --> Champion: 7 days in shadow, ≥3 % better (weighted) and no segment worse than 1 %
    Challenger --> Champion: emergency
    Champion --> ExChampion: replaced
    ExChampion --> Champion: rollback
    ExChampion --> Retired: outside the last 5
    Rejected --> Tombstone: 30 days
    Retired --> Tombstone: 365 days
    Tombstone --> [*]
```

---

## 16. Domain · MIBEL markets over time

What is known and when, for delivery day D (all markets use 15-min periods since Oct-2025).

```mermaid
flowchart LR
    A["D−1 12:00<br/>DAY-AHEAD auction<br/>→ 96 prices for D"] --> B["D−1 15:00<br/>IDA1"]
    B --> C["D−1 22:00<br/>IDA2"]
    C --> E["D 10:00<br/>IDA3<br/>(second half of D)"]
    A -.-> CONT["CONTINUOUS INTRADAY<br/>from D−1 until ~1 h<br/>before each quarter"]
    CONT --> T(["🎯 Target:<br/>weighted average<br/>of each quarter"])
    A --> R(["📏 Baseline to beat:<br/>day-ahead price"])
```

---

## 17. Domain · Point-in-time features

```mermaid
flowchart LR
    T(["instant t"]) --> F{"filter<br/>available_at ≤ t"}
    subgraph Sources
        P1["Day-ahead price of quarter q"]
        P2["Latest IDA price of q"]
        P3["Latest published continuous price"]
        S1["Actual demand and generation"]
        S2["Renewable forecast"]
        W["Weather at 4 nodes<br/>wind 80/120 m → 100 m"]
        G["MIBGAS gas"]
        X["Interconnection with France"]
    end
    P1 & P2 & P3 & S1 & S2 & W & G & X --> F
    F --> D1["Renewable deviation<br/>actual − forecast"]
    F --> D2["Thermal gap<br/>demand − (wind + solar + nuclear + hydro)"]
    F --> D3["Quarter-hourly calendar"]
    D1 & D2 & D3 & F --> FV(["FeatureVector × H"])
```

---

## 18. Domain · Market logic

```mermaid
flowchart TD
    A["The day-ahead market sets a price for quarter q"] --> B{"What happens in real time?"}
    B -- "More wind or sun than forecast" --> C["Surplus of cheap energy<br/>→ intraday BELOW day-ahead"]
    B -- "Less renewable or more demand" --> D["Thermal gap grows<br/>→ intraday ABOVE day-ahead"]
    D --> E["If combined cycles come online:<br/>the price tends towards the gas ceiling"]
    B -- "As forecast" --> F["Intraday ≈ day-ahead"]
```

---

## 19. Future evolution

```mermaid
flowchart LR
    subgraph v1["v1"]
        G1["Single manager"]
        PUB0["Internal dashboards"]
    end
    subgraph fut["Future"]
        HA["Distributed manager<br/>K3s HA · Kafka 3 brokers<br/>Postgres HA · MinIO/S3"]
        PUB["Public metrics page<br/>(GitHub Pages + Actions)"]
        API["Public API and notifications"]
        DA["D+1 day-ahead tournament"]
    end
    G1 ==> HA
    PUB0 ==> PUB
    PUB ==> API
    G1 ==> DA
```

---

## 20. Repository structure

```text
mibel-ops/
├── packages/
│   └── mibel_common/                 # installed on ALL nodes
│       ├── pyproject.toml            #   extras: [ingestor] [manager] [compute]
│       └── mibel_common/
│           ├── contracts/            #   one schema per source + features + prediction + node
│           ├── rules/                #   physical rules (lightweight core, no pandas)
│           ├── features/             #   point-in-time, thermal gap, renewable deviation  [compute]
│           └── config/
│
├── nodes/
│   ├── ingestor/                     # ── INGESTOR · lightweight, systemd, self-contained (ADR-05)
│   │   ├── pyproject.toml            #   package mibel-ingestor · extras [excel] [kafka] [dev]
│   │   ├── requirements.lock.txt     #   runtime pins for the nodes
│   │   ├── config/                   #   ingestor.yaml (sources, cadences, modes) · quality.yaml (DG-E)
│   │   ├── src/mibel_ingestor/
│   │   │   ├── connectors/           #   base.py (port + registry) · one module per source
│   │   │   ├── pipeline.py           #   requests → parse → change detection → gates → outbox
│   │   │   ├── gates.py · store.py · sinks.py · scheduler.py · metrics.py · cli.py
│   │   ├── tests/                    #   contract tests per connector, synthetic payloads
│   │   ├── benchmarks/               #   bench.py: dev PC vs Raspberry Pi
│   │   └── deploy/                   #   install.sh · mibel-ingestor.service · env.example
│   │
│   ├── manager/                      # ── MANAGER · strict coordinator
│   │   ├── consumer/                 #   Kafka → dedup → GE → TimescaleDB · window.ready
│   │   ├── expectations/
│   │   ├── storage/                  #   migrations, compression, wide views
│   │   ├── dataset/                  #   Parquet + DVC
│   │   ├── registry/                 #   aliases, quality gate, promotion, rollback
│   │   ├── orchestration/            #   Prefect flows and automations
│   │   ├── evaluation/               #   metrics, internal baselines, model-free Deepchecks, health states
│   │   ├── node_registry/
│   │   ├── retention/
│   │   ├── dashboards/               #   grafana/ · superset/
│   │   ├── requirements.txt
│   │   └── deploy/                   #   docker-compose.yml · k3s-server/ · traefik/
│   │
│   └── compute/                      # ── COMPUTE · train, serve, predict
│       ├── arena/
│       │   ├── base.py               #   ArenaModel interface
│       │   ├── trees/  neural/  community/
│       │   └── evaluation/           #   walk-forward, model card
│       ├── training/                 #   Job entry point
│       ├── serving/                  #   FastAPI: PIT features + ONNX Runtime inference (CPU/CUDA)
│       ├── requirements.txt
│       └── deploy/                   #   Dockerfile.cuda · Dockerfile.cpu · k8s/ (Deployment, Job, mirroring)
│
├── infra/
│   ├── join-node.sh
│   ├── vpn/
│   └── cloud/                        # generic VM template (cloud-init), no provider-specific services
├── config/                           # settings.yaml · retention.yaml · sources.yaml · quality/{data_gates,service_baseline,promotion}.yaml
├── data/                             # *.dvc
├── tests/                            # cross-node: unit · point-in-time · e2e (node tests live in each node)
├── wip/                              # untested work in progress (notebooks, prototypes); local only, ignored by Git
├── docs/
├── .env.example                      # ESIOS / ENTSO-E tokens (never in the repo)
└── .github/workflows/                # CI (Python version matrix) + images per role
```

Installation per role (no `uv`):
```bash
python -m venv .venv && source .venv/bin/activate
pip install -e packages/mibel_common[manager]    # or [compute]
pip install -r nodes/ingestor/requirements.lock.txt && pip install --no-deps -e nodes/ingestor   # ingestor: self-contained
```
