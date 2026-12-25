# Decisions

Choices the plan left open, and every change from it.

## Changes from the plan

| # | Change | Why |
|---|---|---|
| 1 | Reusing a `transaction_id` for a **different** payment returns 409 instead of the original decision | Otherwise an approved ID could be replayed with a larger amount and come back approved |
| 2 | `fraud_score` is null when Firestore is down | No score was computed; a made-up number would pollute the audit trail and drift checks |
