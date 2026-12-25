# Demo run

Synthetic payments, using the in-repo stand-ins for Firestore and Pub/Sub. The timings describe this computer, not the cloud.

| Check | Result | Detail |
|---|---|---|
| Every request was answered | PASS | 0 failed of 669 |
| Every decision reached the warehouse | PASS | 654 stored of 654 payments |
| Stored decisions match the API's answers | PASS | 0 differ |
| Repeated requests got the original decision | PASS | 0 changed of 15 repeats |
| Each punctual payment was counted once in card state | PASS | 0 exceptions |
| Late payments were stored and flagged | PASS | 10 flagged of 10 sent late |
| Malformed messages went to the dead-letter topic | PASS | 10 of 10 |

| Traffic | Payments | Approved | Review | Blocked |
|---|---|---|---|---|
| normal | 600 | 592 | 8 | 0 |
| card testing (fraud) | 24 | 1 | 7 | 16 |
| high amount (fraud) | 2 | 1 | 1 | 0 |
| unusual country (fraud) | 4 | 0 | 3 | 1 |
| merchant burst (fraud) | 24 | 3 | 9 | 12 |

- API response time: median 13 ms, p95 20 ms, p99 56 ms
- Decision to updated card state: median 38 ms, p95 68 ms
- Warehouse rows: 654 raw, 654 after removing duplicates
