# HOLD control contract (GPU-365)

## Ownership
Backend HOLD code reads PostgreSQL as backend_ro and publishes Kafka commands. It does not read/write recovery DynamoDB. Existing initial job submission to the fencing table is unchanged.
Recovery-controller owns the durable inbox and recovery authority. Data owns Collector, SQL migrations/views, grants and Kafka administration; this PR does not modify those repositories/configurations.

## Existing topics (no provisioning changes here)
- recovery.action: recovery-controller -> Collector, type recovery.state.
- recovery.evidence.request: Backend -> recovery-controller for action recheck_after_repair; classifier retains recheck_fault.
- recovery.evidence.result: controller type recovery.hold_recheck_result and existing classifier type recovery.evidence_recheck_result -> Collector.
All messages use the ordinary schema_version=1 envelope, key=job_id. Unknown-job state snapshots use sourceEventId as key, have no enabled actions. These channels need producer/consumer access and Collector subscriptions supplied by Data.
State snapshots must be excluded from the ordinary incident list; Backend explicitly excludes recovery.state to prevent 30-second heartbeat rows flooding the incident table.

## State projection
Data must expose read-only view data.v_recovery_hold_state:
- source_event_id TEXT primary lookup key
- snapshot JSONB: exact payload from recovery.state
Payload JSON uses camelCase:
sourceEventId, jobId, cluster, generation (original event generation), state, stage, reasonCode,
holdRecordedAt (UTC epoch seconds), blockingEvidence, lastCheck, relocationRequest,
availableActions (array), stateVersion (positive monotonic per sourceEventId), observedAt (RFC3339 UTC).
Highest stateVersion wins. For equal versions, newest observedAt refreshes freshness but must not replace the semantic snapshot with different content. Older versions never overwrite newer ones.
Existing records are backfilled by the controller snapshot loop on startup. Snapshot publishing/commands are separate from urgent STOP/ACK reconciliation.
Backend treats projections older than 90 seconds or timestamps over 30 seconds in the future as stale, and returns no executable actions. Freshness is an observation, never recovery authority.

## Command contract
POST /api/admin/holds/{sourceEventId}/requests includes:
requestId UUID, action, generation, reasonCode, holdRecordedAt, stateVersion, note.
The authenticated server supplies actor; browser-supplied actor is ignored.
Backend emits type recovery.evidence_recheck_requested, source backend:
event_id=hold-recheck-<sourceEventId>-<requestId>, top-level job_id/generation/cluster,
payload: request_id, source_event_id, recovery_id, action, state_version,
hold_recorded_at, reason_code, actor, note, requested_at/expires_at (UTC epoch seconds), signature.
15 minute expiry. Duplicate HTTP sends may re-publish the same UUID while the projection is catching up; controller receipts enforce one command identity and never extend its original expiry or execute twice.
Operator repair commands are HMAC-SHA256 authenticated independently of the current PLAINTEXT Kafka transport.
Signing input is compact UTF-8 JSON array of strings (HTML escaping off, U+2028/U+2029 escaped):
[event_id,occurred_at,source_event_id,request_id,action,job_id,generation,cluster,state_version,
hold_recorded_at,reason_code,actor,note,requested_at,expires_at].
signature is lowercase hex. Shared key stays only in Backend/controller/Gateway Secret; never in the Kafka payload, UI bundle or Git.
The controller verifies signature/scope/expiry/current HOLD/version/cancel status and CAS-stores a one-shot hold_recheck_request on the original record. It never creates a fault, increments generation or releases fencing in the command handler. Existing workflow checks do those operations later.

## Request/result projection
Data must expose data.v_recovery_hold_requests:
- source_event_id TEXT, request_id TEXT, requested_at TIMESTAMPTZ
- request JSONB with sourceEventId, jobId, cluster, actor, generation, stateVersion, holdRecordedAt,
reasonCode, note, expiresAt, status.
status JSON: requestId, action, state, optional message/resultCode/newEventId/resultAt/retryable.
Status after request publication is published; controller feedback request_state accepted/consumed/rejected/expired updates it.
Controller result event_id=hold-recheck-controller/<requestId>/<request_state>:
source recovery-controller, type recovery.hold_recheck_result, original job/generation/cluster,
payload request_id/source_event_id/action/request_state/result_code/state_version/hold_recorded_at/reason_code.
accepted=stored for policy recheck; consumed=workflow consumed the request, not recovery complete.
Controller result codes: recheck_recorded, recheck_consumed, hold_changed, source_not_found,
request_already_pending, request_expired, execute_mode_required.
Join results to original request scope; preserve results that arrive first, so later request ingestion can join them.
Never apply a result to a different request, generation, sourceEventId or HOLD snapshot. Do not let delayed accepted override consumed/rejected/expired.
Classifier results keep their existing result_code contract; status completed, retryable only no_evidence/lookup_failed.
Only backend_ro SELECT on these views is required; no INSERT/UPDATE/DDL/raw-event grants to Backend.

## Deployment
Data implements the two views and result/subscription handling; confirm new and pre-existing HOLD backfill and reverse-order/replay tests.
Deploy controller and Backend/Frontend code, prepare platform/hold-operator via Gitops tools/hold-control/bootstrap_operator.py,
then sync onprem overlays. All onprem control flags are enabled; missing dependencies surface as errors rather than fabricated status.
Bootstrap never overwrites existing secrets or prints passwords/tokens. Login at /api/admin/holds/login over HTTPS.
Backend #63/Frontend #59 earlier direct-DynamoDB HOLD descriptions are superseded by this contract.
No live DB migration, Kafka setup or AWS permission grant is performed by this PR.
