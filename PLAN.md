# FraudStream: Real-Time Payment Fraud Detection on Google Cloud

## 1. Project description

FraudStream scores card payments for fraud while the customer waits. An API
approves, reviews or blocks each payment using the card's recent behaviour. A
streaming pipeline keeps that behaviour up to date, and a BigQuery warehouse
supports analytics, model training and drift monitoring.

**Simulated client:** a mid-size payments company whose nightly fraud reports
find fraud only after the money has gone. It needs decisions at payment time,
an audit trail, and controlled cloud cost.

This is a personal project. The client is simulated and all data is synthetic.

### In scope
- Synthetic payment generator with planted fraud patterns
- Real-time scoring API
- Streaming feature pipeline and historical backfill
- BigQuery warehouse with analytics tables
- Model training, evaluation, registration and drift checks
- Infrastructure as code, CI/CD, monitoring, load tests

### Out of scope
- Real card data, real payments, PCI compliance
- Web frontend (a BI dashboard is enough)
- Multi-region deployment and Kubernetes

## 2. Architecture

```mermaid
flowchart LR
  G[Payment generator] -->|POST /v1/score| A[Scoring API<br/>Cloud Run]
  A -->|read card state| F[(Firestore)]
  A -->|scored event| P[Pub/Sub]
  P --> D[Dataflow]
  D -->|update card state| F
  D -->|clean events| B[(BigQuery)]
  D -->|bad events| Q[Dead-letter topic]
  H[Historical data<br/>Cloud Storage] --> T[Backfill and training<br/>Vertex AI]
  T --> M[Model Registry]
  M -->|model packaged at deploy| A
  B --> R[Dashboard and drift checks]
```

### Payment flow
1. The generator sends a payment to the API.
2. The API reads the card's state from Firestore and computes features.
3. The model returns a score; thresholds turn it into a decision.
4. The API publishes the payment, score, decision and model version to Pub/Sub,
   then responds.
5. Dataflow validates and deduplicates the event, updates card state, and
   writes to BigQuery.

### Key decisions

| Decision | Choice | Reason | Trade-off |
|---|---|---|---|
| Model serving | Inside the Cloud Run API | Can scale to zero; no extra network call | New model needs a redeploy |
| Card state | Firestore | Serverless, has a local emulator | Slower than Redis |
| Streaming | Dataflow (Beam) | Event time, state, deduplication | Bills while running |
| Feature state | Per-minute buckets per card | Windows are computed at read time, so they never go stale | Slightly more work per read |
| Model | XGBoost vs logistic regression baseline | Strong on tabular data | Not deep learning |
| SQL models | Dataform | Native to BigQuery | Less portable than dbt |

**Known limitation:** card state lags by the pipeline delay, so two payments
milliseconds apart may both be scored on the old state. Measure and document it.

## 3. Data

### Payment event

| Field | Type | Notes |
|---|---|---|
| transaction_id | string (UUID) | Deduplication key |
| card_id | string | Synthetic token, never a card number |
| merchant_id | string | |
| merchant_category | string | |
| amount | decimal | Must be above 0 |
| currency | string | INR only in v1 |
| country | string | ISO code |
| channel | string | online, in_store, atm |
| event_time | timestamp (UTC) | |
| schema_version | integer | |

Scored events add `fraud_score`, `decision`, `model_version`, `scored_at`.

Labels (`transaction_id`, `is_fraud`, `label_time`) are kept in a **separate
table** and arrive days later, like real chargebacks. They must never appear in
the payment event.

### Generator
- Fixed random seed; about 0.5% fraud
- History: 90 days, 10,000 cards, about 2 million payments
- Fraud patterns: rapid small payments (card testing), sudden high amount,
  unusual country, burst across many merchants
- Normal customers sometimes look suspicious (travel, large purchases), so the
  problem is not trivially easy
- Can inject duplicates, late events and malformed events

### Features
- Payment count and total amount: last 10 minutes, 1 hour, 24 hours
- Distinct merchants in the last hour
- Amount compared with the card's running average
- Minutes since the previous payment
- Whether the country is new for the card
- Hour of day, channel, merchant category

**Rule:** features use only events before the payment being scored. The API,
pipeline and training all import the same feature code from `src/core`.

### BigQuery tables

| Dataset | Table | Purpose |
|---|---|---|
| raw | transactions | Scored events; partitioned by event date, clustered by card_id |
| raw | labels | Delayed fraud labels |
| analytics | fct_transactions | Payments joined with labels |
| analytics | agg_fraud_daily | Fraud rate, blocked value, false positives |
| ml | training_features | Point-in-time training set |
| ml | drift_metrics | Daily feature and score drift |

## 4. API

| Endpoint | Purpose |
|---|---|
| POST /v1/score | Returns score, decision, reasons, model version |
| GET /health | Liveness |
| GET /ready | Model loaded and dependencies reachable |

- A repeated `transaction_id` returns the original decision.
- If Firestore is unavailable, return `review`; never silently approve.
- If publishing fails, return an error so no decision is lost from the audit
  trail; the client retries with the same ID.
- Requires IAM authentication in the cloud.

## 5. Targets

These are goals, **not results**. Fill in "Actual" only from measured runs.

| Metric | Target | Actual |
|---|---|---|
| API latency p95 | under 150 ms | TBD |
| Sustained load | 200 payments/s for 15 min | TBD |
| Payment to updated card state, p95 | under 10 s | TBD |
| Duplicate rows in analytics tables | 0 | TBD |
| PR-AUC | Beats the baseline | TBD |
| Recall at 1% false-positive rate | Report | TBD |
| Core code test coverage | at least 80% | TBD |
| Cost per million payments | Report | TBD |

Model scores on synthetic data reflect planted patterns. Say so wherever they
are reported.

## 6. Repository

```text
fraudstream/
  src/
    core/          schemas, feature logic, shared by everything
    generator/     history and live traffic
    api/           FastAPI service
    pipeline/      Beam streaming job
    training/      backfill, train, evaluate, register
    monitoring/    drift checks
  sql/             Dataform models and assertions
  infra/           Terraform
  tests/           unit, integration, load
  docs/            decisions, results, runbook
  .github/workflows/
  docker-compose.yml
  Makefile
  README.md
```

## 7. Build phases

### Local: no cloud cost

**Phase 1: Foundation and data**
- Repository, linting, tests, CI, schemas, generator
- Done when: `make data` gives identical output for the same seed, and tests pass

**Phase 2: Features and model**
- Shared features, point-in-time backfill, baseline, XGBoost, evaluation report
- Split by time: train on days 1-60, validate on 61-75, test on 76-90
- Choose thresholds on validation data only
- Done when: a test proves no future data leaks, and the report is generated

**Phase 3: Scoring API**
- Endpoints, Firestore state, retries, failure handling, Docker image
- Done when: tests cover success, repeats, bad input and Firestore failure

**Phase 4: Streaming pipeline**
- Validation, deduplication, card state, dead-letter handling
- Events over 10 minutes late are stored and flagged but do not update state
- Done when: tests cover duplicate, late and malformed events, and live features
  match backfill features for the same payments

**Phase 5: Local end-to-end**
- Docker Compose with Pub/Sub and Firestore emulators; a local sink replaces
  BigQuery
- Done when: `make demo` runs the full flow with one command

### Free Google Cloud check: do this before Phase 6

Check Google's current free trial and Free Tier pages, ask me whether my account
is eligible, then show me this table filled in and wait for my choice.

| Service | Free? | If not free, use |
|---|---|---|
| Pub/Sub | | Pub/Sub emulator, local |
| Dataflow | | Beam, run locally |
| BigQuery | | DuckDB, local |
| Firestore | | Firestore emulator, local |
| Cloud Run | | Docker, local |
| Vertex AI | | Train locally, save the model as a file |

- "Free" means covered by the Free Tier or by my remaining trial credit.
- Use the free Google Cloud service where there is one, otherwise the
  alternative.
- If no Google Cloud service is free for me, finish the project locally and
  describe it as local in the README.

### Cloud: ask for approval first

**Phase 6: Infrastructure**
- Terraform for all resources, least-privilege service accounts, budget alert,
  keyless GitHub deployment, `make destroy`
- Done when: the plan and cost estimate are reviewed, then deploy and smoke test
  succeed

**Phase 7: Warehouse and ML in the cloud**
- Load history, Dataform tables and assertions, Vertex AI training, model
  registration, drift job, dashboard
- Compare query cost before and after partitioning and clustering
- Done when: assertions pass and the API reports the registered model version

**Phase 8: Prove it**
- Load test, failure tests (worker loss, bad schema, traffic spike), alerts
- Fill in the results table, finish README and diagram, record demo
- Done when: every "Actual" is measured or marked not met, and resources are
  destroyed

## 8. Cost control
- Finish Phases 1-5 before creating cloud resources.
- Budget alerts only notify; **they do not stop spending**.
- Dataflow is the main always-on cost. Run it only for tests and demos, with a
  worker limit.
- Do not create a Vertex AI online endpoint.
- Use one region and set maximum bytes billed on BigQuery queries.
- Run `make destroy` after each cloud session, then check the billing page.
- Estimate cost from current GCP pricing in Phase 6, before deploying.

## 9. Rules for Claude Code
1. Build phases in order. Run the tests and commit after each phase.
2. Continue through Phases 1-5 without stopping unless blocked.
3. Stop before Phase 6. Get approval before creating any paid resource.
4. Never commit credentials or use real personal data.
5. Never invent metrics. Unmeasured values stay "TBD".
6. Do not weaken or skip a test to make it pass.
7. Check current official documentation for library and GCP versions, then pin
   them.
8. Record any change from this plan in `docs/decisions.md`.
