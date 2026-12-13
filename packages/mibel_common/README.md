# mibel_common

Shared package installed on the **manager and compute nodes**. The ingestor stays self-contained (ADR-05) except for `contracts.wire`, the wire contract it encodes and the manager decodes (A-32). See [docs/03_diagrams.md](../../docs/03_diagrams.md) §5 and §20, and user story US-01 in [docs/02_user_stories.md](../../docs/02_user_stories.md).

| Module | Content | Installed on |
|---|---|---|
| `contracts/` | `wire.py`: `mibel.observations/1` and `mibel.dlq/1` (encode, decode, ids), standard library only. Later: `FeatureVector`, `PredictionBatch`, `SkippedWindow`, `NodeRegistration` | Ingestor (`wire` only), manager, compute |
| `rules/` | Validation rules for the manager and compute nodes (DG-P). The ingestor's DG-E rules live in the self-contained ingestor (ADR-05) | Manager, compute |
| `features/` | Point-in-time feature library (thermal gap, renewable deviation, lags, calendar) | Compute (`[compute]` extra) |
| `config/` | Loading and validation of `config/*.yaml` | All |

## Install
Always from this directory, never from PyPI (a package with the same name there would be someone else's):
`pip install -e packages/mibel_common` from the repository root, before installing a node. The nodes do not
list it in their dependencies for that reason (A-32).

Tests: `pytest` from `packages/mibel_common/`. `tests/fixtures/` holds synthetic messages produced by the
ingestor's encoder before the move; the encoder must keep producing them byte for byte.

Status: `contracts.wire` built (M3); the other modules are empty. Prototypes are developed first in
[wip/](../../wip/README.md).
