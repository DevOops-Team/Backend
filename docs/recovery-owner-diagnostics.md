# Recovery owner diagnostics

`GET /api/admin/holds/{eventId}` retains the PostgreSQL hold state and action authorization as before. Its optional `recoveryContext` is diagnostic only and is never accepted in recheck requests.

- PostgreSQL `data.v_recovery_hold_state.snapshot.relatedEventId` is decoded as `relatedEventId`. This is an explicit controller-projected link, not the current job lock owner.
- Read the selected DynamoDB inbox item `event#{sourceEventId}` to recover `related_event_id` when present. Verify the selected job, event ID and original generation before using it.
- Read `FENCING_TABLE` by `job_id` with `ConsistentRead`. Its `recovery_id` is the owner **at lookup time**.
- Fetch each distinct referenced recovery inbox item by `pk=event#{recovery_id}` and verify its event ID and job. Return only original event ID/category, state/stage, RR and old/new generations. Never return raw inbox documents or credentials.
- Re-read fencing after looking up the owner. If ID, generation or phase moved, clear the current-owner evidence and return `changed`.
- No explicit link means `not_recorded`, even when there is a current owner. No item, access failure and an identity mismatch are distinct. Partial diagnostic failure does not make the PostgreSQL HOLD disappear or authorize a recheck.

The endpoint remains operator-only and `no-store`. Lookups are bounded to five keyed reads with a shared two-second timeout, only when HOLD detail is opened/refreshed. The incidents list does not perform DynamoDB fan-out.

Configuration: `RECOVERY_TABLE` defaults to `devoops-prod-recovery`; existing `FENCING_TABLE` and AWS region/credentials are reused. Backend needs `dynamodb:GetItem` on fencing and recovery, restricted to `event#*` keys on recovery. Apply the reviewed IaC policy before rollout. No PostgreSQL migration is required: the existing projected JSON retains `relatedEventId`.

This is not a historical lock-owner audit. The current fencing item cannot prove who owned the lock on December 10. The UI labels current ownership separately from explicit persisted correlation and shows the lookup time. If an old record lacks a link, it stays unknown; recover it from retained controller logs instead of inventing an association.

Local full tests require the repository Go version and npm dependencies. Regression cases cover different current/linked recovery IDs, missing links, cross-job data, wrong generations, denied reads and racing ownership; frontend cases cover missing evidence and `other` display.
