# Runbook

Local system only. Cloud steps will be added in Phase 6.

| Symptom | Likely cause | What to do |
|---|---|---|
| `/ready` returns 503 | The reply names the dependency that is down | Check that container's log |
| Every decision is `review` with `card_state_unavailable` | Firestore is unreachable or slower than `STORE_TIMEOUT_S` | Restore Firestore. No restart is needed |
| One card is always sent to review | Its state document is corrupt; the pipeline logs `unreadable state` | Delete `cards/<card_id>`. State rebuilds from the next payment |
| Pipeline logs `CardBusy` | Many payments for one card at the same moment | Nothing; Beam tries again and each payment is counted once |
| API returns 503 on `/v1/score` | Pub/Sub publishing failed | Clients retry with the same ID. Check the topic exists |
| API won't start: "different features" | The model was trained by other code | `make train`, then rebuild |
| Dead letters are growing | A producer is sending bad events | Read `reasons`; decode `payload_base64` |
| Local pipeline restarts after a quiet spell | Beam's local runner stops if Pub/Sub has no messages for 30 seconds on some servers | Compose restarts it. Repeats are still counted once |

## Settings for the API

| Variable | Default | Meaning |
|---|---|---|
| `GOOGLE_CLOUD_PROJECT` | required | Project ID |
| `MODEL_DIR` | `artifacts/model` | Folder with the packaged model |
| `SCORED_TOPIC` | `scored-payments` | Topic for scored events |
| `STORE_TIMEOUT_S` | `0.4` | Limit for each Firestore attempt |
| `STORE_ATTEMPTS` | `2` | Attempts before falling back to review |
| `PUBLISH_TIMEOUT_S` | `2.0` | Limit for publishing |

## Logs

`make demo` leaves logs in `run/services.log`. `make demo-local` leaves one file per service in
`run/`.
