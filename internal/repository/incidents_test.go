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
