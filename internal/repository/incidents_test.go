package repository

import (
	"context"
	"os"
	"testing"

	"github.com/DevOops-Team/Backend/internal/model"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestIncidentQueryAgainstDataView(t *testing.T) {
	dsn := os.Getenv("BACKEND_TEST_INCIDENT_PG")
	if dsn == "" {
		t.Skip("disposable Data database not configured")
	}
	ctx := t.Context()
	owner, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close(context.Background())
	_, err = owner.Exec(ctx, `INSERT INTO data.events(event_id,schema_version,type,topic,occurred_at,job_id,generation,node,payload,kafka_partition,kafka_offset) VALUES
 ('gpu352-user',1,'fault.detected','gpu.fault','2026-12-04T00:00:00Z','abc123',1,'same-node','{"category":"app","suggested_action":"refuse","raw":{"log_line":"reduce batch"}}',0,1),
 ('gpu352-other',1,'fault.detected','gpu.fault','2026-12-04T00:00:00Z','def456',1,'same-node','{"category":"app","suggested_action":"refuse"}',0,2),
 ('gpu352-resumed',1,'job.resumed','job.lifecycle','2026-12-04T00:01:00Z','abc123',2,'same-node','{}',0,3),
 ('gpu352-platform',1,'fault.detected','gpu.fault','2026-12-04T00:02:00Z',NULL,NULL,'same-node','{"category":"infra"}',0,4)
 ON CONFLICT(event_id) DO NOTHING`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_, _ = owner.Exec(context.Background(), "DELETE FROM data.events WHERE event_id LIKE 'gpu352-%'")
	}()
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.User = "backend_ro"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	r := &JobRecords{pool: pool}
	rows, err := r.Incidents(ctx, model.IncidentQuery{JobID: "abc123", Origin: "user", Limit: 101})
	if err != nil || len(rows) != 1 || rows[0].ID != "gpu352-user" || rows[0].SuggestedAction != "refuse" || rows[0].Topic != "gpu.fault" {
		t.Fatalf("user rows %+v: %v", rows, err)
	}
	rows, err = r.Incidents(ctx, model.IncidentQuery{JobID: "abc123", IncludeLifecycle: true, Limit: 1})
	if err != nil || len(rows) != 1 || rows[0].ID != "gpu352-resumed" {
		t.Fatalf("flow %+v %v", rows, err)
	}
	before := rows[0].Time
	rows, err = r.Incidents(ctx, model.IncidentQuery{JobID: "abc123", IncludeLifecycle: true, Before: &before, BeforeID: rows[0].ID, Limit: 101})
	if err != nil || len(rows) != 1 || rows[0].ID != "gpu352-user" {
		t.Fatalf("older flow %+v %v", rows, err)
	}
}

// Uses the disposable Data schema, including migration 021. No production writes.
func TestIncidentHoldResolutionProjection(t *testing.T) {
	dsn := os.Getenv("BACKEND_TEST_INCIDENT_PG")
	if dsn == "" {
		t.Skip("disposable Data database not configured")
	}
	ctx := t.Context()
	owner, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close(context.Background())
	_, err = owner.Exec(ctx, `INSERT INTO data.events(event_id,schema_version,type,topic,occurred_at,job_id,generation,cluster,payload,kafka_partition,kafka_offset) VALUES
 ('gpu349-held',1,'recovery.held','recovery.action',now(),'gpu349-job',1,'eks-a','{"state":"HOLD","recovery_id":"gpu349-source","source_event_id":"gpu349-source","reason":"another recovery holds job lock"}',0,34901);
 INSERT INTO data.recovery_hold_state(source_event_id,state_version,observed_at,snapshot,event_id) VALUES
 ('gpu349-source',2,now(),'{"sourceEventId":"gpu349-source","jobId":"gpu349-job","state":"IGNORED","reasonCode":"existing_recovery_linked","relatedEventId":"gpu349-first"}','gpu349-state')`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_, _ = owner.Exec(context.Background(), `DELETE FROM data.events WHERE event_id='gpu349-held'; DELETE FROM data.recovery_hold_state WHERE source_event_id='gpu349-source'`)
	}()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	repo := &JobRecords{pool: pool}
	rows, err := repo.Incidents(ctx, model.IncidentQuery{JobID: "gpu349-job", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].CurrentRecoveryState != "IGNORED" || rows[0].RelatedRecoveryID != "gpu349-first" {
		t.Fatalf("unexpected projection: %+v", rows)
	}

	// collector_unhealthy is not itself VPN proof; only the explicit controller marker is.
	if rows[0].VPNIncident {
		t.Fatal("generic snapshot incorrectly marked VPN")
	}
	_, err = owner.Exec(ctx, `UPDATE data.recovery_hold_state SET snapshot=snapshot || '{"cluster":"eks-a","serviceInterruption":{"kind":"vpn","blocked":true}}'::jsonb WHERE source_event_id='gpu349-source'`)
	if err != nil {
		t.Fatal(err)
	}
	rows, err = repo.Incidents(ctx, model.IncidentQuery{JobID: "gpu349-job", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || !rows[0].VPNIncident {
		t.Fatalf("missing VPN marker: %+v", rows)
	}
	// A job-ID mismatch never assigns another job's latest state to the historical row.
	_, err = owner.Exec(ctx, `UPDATE data.recovery_hold_state SET snapshot=jsonb_set(snapshot,'{jobId}','"different-job"') WHERE source_event_id='gpu349-source'`)
	if err != nil {
		t.Fatal(err)
	}
	rows, err = repo.Incidents(ctx, model.IncidentQuery{JobID: "gpu349-job", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].CurrentRecoveryState != "" || rows[0].VPNIncident {
		t.Fatalf("cross-job projection: %+v", rows)
	}
}
