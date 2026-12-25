# Decisions

## Changes from the plan

| # | Change | Why |
|---|---|---|
| 1 | Reusing a `transaction_id` for a **different** payment returns 409 instead of the original decision | Otherwise an approved ID could be replayed with a larger amount and come back approved |
| 2 | `fraud_score` is null when Firestore is down | No score was computed. A made-up number would pollute the audit trail and drift checks |
| 3 | Payments dated over 5 minutes in the future are refused | One bad clock would push genuine activity out of the card's state |
| 4 | Added `make demo-local` and the stand-ins in `tests/fakes` | Tests and the demo can run without Docker. CI also runs against Google's emulators |
| 5 | `infra/`, `sql/` and `src/monitoring/` do not exist yet | They belong to Phases 6-7, and their content depends on which cloud services are chosen |

## Choices the plan left open

**Card state is one opaque value per card.** Firestore indexes every field of a map, so 1,455
separate minute buckets would make each write slow and costly.

**Recent transaction IDs are stored inside card state.** "Was this counted?" and "count it" are
then one atomic write. A worker can die at any point and the retry is safe. Beam's own
deduplication also runs, but it is forgotten when a job is replaced.

**Every part of state is a sum, a maximum or a set.** Order of arrival can't change the result.
Amounts are whole paise, because adding floats in a different order gives different totals.

**A repeated request is always published again.** The API can't tell whether the first attempt
failed just before or just after publishing. The pipeline removes duplicates, so publishing
twice is safe and never publishing is not.

**Lateness is measured to when the API saw the payment**, not when the pipeline did. A backlog
therefore never makes punctual payments count as late.

**The pipeline stores a row even when card state says "duplicate".** The first attempt may have
updated state and died before storing. The analytics layer keeps one row per transaction.

**A corrupt card document does not stop the pipeline.** The row is stored as `unreadable_state`,
and the API sends that card's payments to review.

**Blocked payments still count as card activity.** An attack is visible only if its failed
attempts are counted.

**A card's first payment is treated as neutral**, not as a new country or an unusual amount.

**Two thresholds, set by false-positive rate on validation data.** At most 1% of genuine
payments are reviewed or blocked, and at most 0.1% are blocked.

**The confidence interval resamples cards, not payments.** Fraud comes in bursts on one card, so
treating payments as independent would overstate certainty.

## Versions

Checked against the official package indexes and docs on 25 December 2026. Python is 3.12, which
Beam 2.79 supports. Direct dependencies are pinned in `pyproject.toml` and everything else in
`uv.lock`. The emulator image is `google-cloud-cli:594.0.0-emulators`.

## Not yet verified

The Docker images and Compose file were built and run on a stand-in base image, because the
build machine could not download from Docker Hub or gcr.io. The first `make test-emulators` and
`make demo` on a normal computer, or the first CI run, will be the first time this code meets
Google's own emulators.
