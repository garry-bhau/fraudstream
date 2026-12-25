# FraudStream

Scores card payments for fraud while the customer waits. An API approves, reviews or blocks
each payment using the card's recent behaviour, and a streaming pipeline keeps that behaviour
up to date.

> **Personal project.** The client is simulated and all data is synthetic. No real cards,
> customers or payments are involved.

**Status:** Phases 1-5 of [the plan](PLAN.md) are done and run on one computer. Nothing is
deployed to Google Cloud yet. The warehouse, Terraform and drift checks belong to Phases 6-8.

## Run it

You need [uv](https://docs.astral.sh/uv/), Docker and `make`. No cloud account is needed.

- **Windows:** use WSL 2 (Ubuntu), with Docker Desktop's WSL integration turned on.
- **Mac:** run `brew install libomp` first, which XGBoost needs. Apple silicon is recommended,
  because some libraries have no ready-made build for Intel Macs.

```bash
make setup    # install the pinned dependencies
make demo     # generate data, train, start everything, send traffic, check the results
```

The first `make demo` generates 2 million payments and trains the model, which takes a few
minutes. Later runs reuse both. No Docker? `make demo-local` runs the same flow with small
in-repo stand-ins for Firestore and Pub/Sub.

| Command | What it does |
|---|---|
| `make test` | All tests with coverage; needs no Docker |
| `make lint` | Formatting, lint and type checks |
| `make data` | The 90-day history; the same seed gives identical files |
| `make train` | Backfill features, train, write the [model report](docs/results/model_report.md) |
| `make test-emulators` | Integration tests against Google's emulators |

## How it works

```mermaid
flowchart LR
  G[Payment generator] -->|POST /v1/score| A[Scoring API]
  A <-->|card state, saved decisions| F[(Firestore)]
  A -->|scored event| P[Pub/Sub]
  P --> D[Beam pipeline]
  D -->|update card state| F
  D -->|clean events| W[(Local files<br/>BigQuery in Phase 7)]
  D -->|bad events| Q[Dead-letter topic]
  H[90-day history] --> T[Backfill and training]
  T -->|model packaged in image| A
  T -->|starting card state| F
```

1. The API reads the card's state and any earlier decision for this transaction in one call.
2. It computes features, scores them, and turns the score into a decision with two thresholds.
3. It saves the decision, publishes it, and only then answers.
4. The pipeline validates and deduplicates the event, updates card state, and stores the row.

### When things go wrong

| Situation | What happens |
|---|---|
| Same request sent twice | The original decision comes back |
| Same transaction ID, different payment | Refused with 409 |
| Firestore is down | The payment goes to `review`, never `approve` |
| Pub/Sub is down | 503, so no decision is lost; retrying with the same ID is safe |
| Event delivered twice, or a worker dies half way | Counted once in card state |
| Event over 10 minutes late | Stored and flagged; card state is not changed |
| Malformed event | Sent to the dead-letter topic with the reason |

### Why the features can be trusted

The API, the pipeline and training all use [`src/core/features.py`](src/core/features.py).
Tests prove that:

- features equal a separate recount of strictly earlier payments, and changing the future
  changes nothing in the past;
- the model sees exactly the same numbers live as in training;
- card state is the same whatever order events arrive in, and however often they repeat.

## Results

| Metric | Target | Actual |
|---|---|---|
| API latency p95 | under 150 ms | TBD (cloud) |
| Sustained load | 200 payments/s for 15 min | TBD (cloud) |
| Payment to updated card state, p95 | under 10 s | TBD (cloud) |
| Duplicate rows in analytics tables | 0 | TBD (cloud) |
| PR-AUC | Beats the baseline | 0.619 against 0.465 for logistic regression |
| Recall at 1% false-positive rate | Report | 75.6% |
| Core code test coverage | at least 80% | 98% |
| Cost per million payments | Report | TBD (cloud) |

The model scores are on **synthetic data** and reflect planted fraud patterns. They say nothing
about real fraud. A local demo run is in [docs/results/demo_report.md](docs/results/demo_report.md);
its timings describe one computer, not the cloud targets above. That run used the in-repo
stand-ins for Firestore and Pub/Sub. CI repeats it with Google's emulators.

## Known limitations

- Card state lags by the pipeline delay, so payments milliseconds apart may both be scored on
  the old state.
- If Firestore fails, a payment gets `review`. A retry after recovery is scored afresh and may
  get a different answer. The pipeline keeps the first event it sees.
- Windows are whole minutes: "last 10 minutes" covers between 9 and 10 minutes.
- Beam's local runner is for development. It acknowledges messages before processing them, so a
  crash can lose a few. Dataflow does not work that way.

## Code

```text
src/core/        schemas, features, model wrapper; shared by everything
src/generator/   history, live traffic, demo checks
src/api/         FastAPI service
src/pipeline/    Beam streaming job
src/training/    backfill, training, evaluation
tests/           unit and integration tests, and the gRPC stand-ins
docs/            decisions, runbook, results, Google Cloud free-tier check
```
