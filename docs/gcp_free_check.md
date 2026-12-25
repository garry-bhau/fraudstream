# Free Google Cloud check

Checked on 25 December 2026 against Google's
[Free Program page](https://docs.cloud.google.com/free/docs/free-cloud-features). Limits can
change, so check again before deploying.

| Service | Free Tier, with any active billing account | Covered by the $300 trial credit? | If not free, use |
|---|---|---|---|
| Pub/Sub | 10 GiB of messages a month | Yes | Pub/Sub emulator, local |
| Dataflow | **None listed** | Yes | Beam, run locally |
| BigQuery | 1 TiB of queries and 10 GiB of storage a month | Yes | DuckDB, local |
| Firestore | 1 GiB; 50,000 reads and 20,000 writes a day | Yes | Firestore emulator, local |
| Cloud Run | 2 million requests, 180,000 vCPU-seconds and 360,000 GB-seconds a month | Yes | Docker, local |
| Vertex AI | **None listed** | **No**, if the trial started or was upgraded on or after 16 November 2026 | Train locally, save the model as a file |

- The trial gives $300 for 90 days, only to people who have never paid for Google Cloud, Maps
  Platform or Firebase and have not had the trial before.
- Each payment uses two Firestore writes, so the Free Tier covers about 10,000 payments a day.
  The planned load test (200 a second for 15 minutes) is 180,000 payments and goes over it.
- Cloud Storage is free only in `us-east1`, `us-west1` and `us-central1`.

**Waiting for a decision before Phase 6.** Nothing has been created in Google Cloud.
