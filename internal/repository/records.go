package repository

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/DevOops-Team/Backend/internal/model"
)

// queryTimeout keeps a slow database from holding a screen poll (backend_ro also has statement_timeout 5s).
const queryTimeout = 3 * time.Second

// JobRecords reads the data database (PostgreSQL gpuf_data, Data repo db/) as backend_ro: data.v_job_status
// for the screens and data.job_runs · data.checkpoints for the timeline. The collector writes them from
// Kafka job.lifecycle (GPU-141 · GPU-185).
type JobRecords struct {
	pool           *pgxpool.Pool // nil = not configured: reads return nothing
	recoveryMu     sync.Mutex
	recoveryUntil  time.Time
	recoveryGroups []recoveryIncidentGroup
}

// NewJobRecords connects with the standard libpq environment (PGHOST · PGPORT · PGDATABASE · PGUSER ·
// PGPASSWORD · PGSSLMODE). Without PGHOST it returns records that report nothing (local runs), so the
// screens show the management cluster's state only. Connections open lazily: a database that is down
// at start does not stop the server.
func NewJobRecords(ctx context.Context, host string) (*JobRecords, error) {
	if host == "" {
		return &JobRecords{}, nil
	}
	cfg, err := pgxpool.ParseConfig("")
	if err != nil {
		return nil, fmt.Errorf("data database config: %w", err)
	}
	cfg.MaxConns = 4 // backend_ro CONNECTION LIMIT 10 across 3 replicas
	cfg.ConnConfig.RuntimeParams["application_name"] = "backend"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("data database pool: %w", err)
	}
	return &JobRecords{pool: pool}, nil
}

func (r *JobRecords) Close() {
	if r.pool != nil {
		r.pool.Close()
	}
}

// Statuses returns the v_job_status rows of the given jobs (jobs without a row are left out).
func (r *JobRecords) Statuses(ctx context.Context, ids []string) ([]model.StatusRow, error) {
	if r.pool == nil || len(ids) == 0 {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	rows, err := r.pool.Query(ctx, `
		SELECT job_id, generation, exp_id, cluster, state, submitted_at, started_at, ended_at, recovery_count,
		       progress_status, step, total_steps, loss, progress_updated_at, last_approved_step, last_approved_at
		FROM data.v_job_status WHERE job_id = ANY($1)`, ids)
	if err != nil {
		return nil, fmt.Errorf("query v_job_status: %w", err)
	}
	defer rows.Close()
	var out []model.StatusRow
	for rows.Next() {
		var s model.StatusRow
		if err := rows.Scan(&s.JobID, &s.Generation, &s.ExpID, &s.Cluster, &s.State, &s.SubmittedAt, &s.StartedAt,
			&s.EndedAt, &s.RecoveryCount, &s.ProgressStatus, &s.Step, &s.TotalSteps, &s.Loss, &s.ProgressUpdatedAt,
			&s.LastApprovedStep, &s.LastApprovedAt); err != nil {
			return nil, fmt.Errorf("scan v_job_status: %w", err)
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// Gone returns the v_job_status rows of jobs whose JobSets are not among ids but that the list still shows
// (GPU-204): stopped or cancelled, fenced or failed (the relocator took the generation's JobSet down and has
// not created the next one yet, GPU-332) or not ended (a stop whose end event has not arrived). Only
// completed jobs stay out: they have no reason to lose their JobSet except a delete. A deleted job that
// failed is left out by JobService.gone, which lists only jobs S3 still has.
func (r *JobRecords) Gone(ctx context.Context, ids []string) ([]model.StatusRow, error) {
	if r.pool == nil {
		return nil, nil
	}
	if ids == nil {
		ids = []string{} // a NULL array would make NOT (... = ANY) NULL and hide every row
	}
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	rows, err := r.pool.Query(ctx, `
		SELECT s.job_id, s.generation, s.exp_id, s.cluster, s.state, s.submitted_at, s.started_at, s.ended_at,
		       s.recovery_count, s.progress_status, s.step, s.total_steps, s.loss, s.progress_updated_at,
		       s.last_approved_step, s.last_approved_at,
		       (SELECT min(r.submitted_at) FROM data.job_runs r WHERE r.job_id = s.job_id)
		FROM data.v_job_status s
		WHERE NOT (s.job_id = ANY($1)) AND s.state <> 'COMPLETED'`, ids)
	if err != nil {
		return nil, fmt.Errorf("query v_job_status: %w", err)
	}
	defer rows.Close()
	var out []model.StatusRow
	for rows.Next() {
		var s model.StatusRow
		if err := rows.Scan(&s.JobID, &s.Generation, &s.ExpID, &s.Cluster, &s.State, &s.SubmittedAt, &s.StartedAt,
			&s.EndedAt, &s.RecoveryCount, &s.ProgressStatus, &s.Step, &s.TotalSteps, &s.Loss, &s.ProgressUpdatedAt,
			&s.LastApprovedStep, &s.LastApprovedAt, &s.FirstSubmittedAt); err != nil {
			return nil, fmt.Errorf("scan v_job_status: %w", err)
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// History returns the job's generations and approved checkpoints, oldest first.
func (r *JobRecords) History(ctx context.Context, jobID string) ([]model.RunRecord, []model.CheckpointRecord, error) {
	if r.pool == nil {
		return nil, nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()

	rows, err := r.pool.Query(ctx, `
		SELECT generation, cluster, queue, submitted_at, started_at, ended_at, end_reason
		FROM data.job_runs WHERE job_id = $1 ORDER BY generation`, jobID)
	if err != nil {
		return nil, nil, fmt.Errorf("query job_runs: %w", err)
	}
	var runs []model.RunRecord
	for rows.Next() {
		var run model.RunRecord
		if err := rows.Scan(&run.Generation, &run.Cluster, &run.Queue, &run.SubmittedAt, &run.StartedAt,
			&run.EndedAt, &run.EndReason); err != nil {
			rows.Close()
			return nil, nil, fmt.Errorf("scan job_runs: %w", err)
		}
		runs = append(runs, run)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}

	rows, err = r.pool.Query(ctx, `
		SELECT generation, step, approved_at FROM data.checkpoints WHERE job_id = $1 ORDER BY generation, step`, jobID)
	if err != nil {
		return nil, nil, fmt.Errorf("query checkpoints: %w", err)
	}
	defer rows.Close()
	var ckpts []model.CheckpointRecord
	for rows.Next() {
		var c model.CheckpointRecord
		if err := rows.Scan(&c.Generation, &c.Step, &c.ApprovedAt); err != nil {
			return nil, nil, fmt.Errorf("scan checkpoints: %w", err)
		}
		ckpts = append(ckpts, c)
	}
	return runs, ckpts, rows.Err()
}

// approvedColumns are the data.checkpoints columns scanned by scanApproved.
const approvedColumns = `generation, step, format, world_size, manifest_key, size_bytes, approved_at`

func scanApproved(row pgx.Row) (model.ApprovedCheckpoint, error) {
	var c model.ApprovedCheckpoint
	var worldSize int16
	err := row.Scan(&c.Generation, &c.Step, &c.Format, &worldSize, &c.ManifestKey, &c.SizeBytes, &c.ApprovedAt)
	c.WorldSize = int(worldSize)
	return c, err
}

// oneApproved runs a query for at most one data.checkpoints row; nil when there is none.
func (r *JobRecords) oneApproved(ctx context.Context, query string, args ...any) (*model.ApprovedCheckpoint, error) {
	if r.pool == nil {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	c, err := scanApproved(r.pool.QueryRow(ctx, query, args...))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("query checkpoints: %w", err)
	}
	return &c, nil
}

// FinalCheckpoint returns the job's newest approved checkpoint (highest generation, then step), or nil when
// it has none. Only approved checkpoints reach data.checkpoints (checkpoint.approved).
func (r *JobRecords) FinalCheckpoint(ctx context.Context, jobID string) (*model.ApprovedCheckpoint, error) {
	return r.oneApproved(ctx, `SELECT `+approvedColumns+`
		FROM data.checkpoints WHERE job_id = $1 ORDER BY generation DESC, step DESC LIMIT 1`, jobID)
}

// Checkpoint returns one approved checkpoint of the job, or nil when there is no such row (GPU-369).
func (r *JobRecords) Checkpoint(ctx context.Context, jobID string, generation int, step int64) (*model.ApprovedCheckpoint, error) {
	return r.oneApproved(ctx, `SELECT `+approvedColumns+`
		FROM data.checkpoints WHERE job_id = $1 AND generation = $2 AND step = $3`, jobID, generation, step)
}

// Checkpoints returns every approved checkpoint of the job in step order (then generation), for picking one
// to download while it trains (GPU-369). Nothing when the database is not configured.
func (r *JobRecords) Checkpoints(ctx context.Context, jobID string) ([]model.ApprovedCheckpoint, error) {
	if r.pool == nil {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	rows, err := r.pool.Query(ctx, `SELECT `+approvedColumns+`
		FROM data.checkpoints WHERE job_id = $1 ORDER BY step, generation`, jobID)
	if err != nil {
		return nil, fmt.Errorf("query checkpoints: %w", err)
	}
	defer rows.Close()
	var out []model.ApprovedCheckpoint
	for rows.Next() {
		c, err := scanApproved(rows)
		if err != nil {
			return nil, fmt.Errorf("scan checkpoints: %w", err)
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// Timeline reads the job screen's timeline from data.v_job_timeline (Data db/017, GPU-368), oldest first.
func (r *JobRecords) Timeline(ctx context.Context, jobID string) ([]model.TimelineEntry, error) {
	if r.pool == nil {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	rows, err := r.pool.Query(ctx, `
		SELECT occurred_at, generation, kind, COALESCE(cluster, ''), from_step, message
		FROM data.v_job_timeline WHERE job_id = $1 ORDER BY occurred_at, event_id`, jobID)
	if err != nil {
		return nil, fmt.Errorf("query v_job_timeline: %w", err)
	}
	defer rows.Close()
	var out []model.TimelineEntry
	for rows.Next() {
		var e model.TimelineEntry
		if err := rows.Scan(&e.Time, &e.Generation, &e.Kind, &e.Cluster, &e.FromStep, &e.Message); err != nil {
			return nil, fmt.Errorf("scan v_job_timeline: %w", err)
		}
		e.Time = e.Time.UTC()
		out = append(out, e)
	}
	return out, rows.Err()
}
