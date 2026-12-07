package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/DevOops-Team/Backend/internal/model"
)

// The trained model is the final approved checkpoint of a finished job (ADR-30); any earlier approved
// checkpoint can be downloaded the same way, also while the job trains (GPU-369). The ckpt-sidecar uploads
// it to jobs/<id>/gen-NNNN/step-NNNNNNNN/ and writes manifest.json last (Data checkpoint/ckpt/storage.py);
// the collector records its manifest_key in data.checkpoints. The manifest is the list of files a
// download may sign, so a request can never reach another key. Downloads are presigned S3 URLs: the
// browser fetches the files from S3 directly (GPU-190).

// checkpointManifest is the part of the sidecar's manifest.json the backend reads.
type checkpointManifest struct {
	Files []struct {
		Name      string `json:"name"`
		SizeBytes int64  `json:"size_bytes"`
		SHA256    string `json:"sha256"`
	} `json:"files"`
}

// ModelURLTTL is how long a signed download link works. It is signed when the user clicks, so it only has
// to outlive the start of the download.
const ModelURLTTL = 15 * time.Minute

// trainedModel is one approved checkpoint with the S3 prefix of its files.
type trainedModel struct {
	model.TrainedModel
	prefix string
}

// Model returns the final checkpoint of a finished job: 409 while it has not succeeded, 404 when no
// checkpoint was approved.
func (s *JobService) Model(ctx context.Context, id string) (model.TrainedModel, error) {
	m, err := s.trainedModel(ctx, id)
	return m.TrainedModel, err
}

// ModelFileURL signs a download of one file of the trained model; only names in its manifest are allowed.
func (s *JobService) ModelFileURL(ctx context.Context, id, name string) (string, error) {
	if !safeName(name) {
		return "", invalid("invalid file name")
	}
	m, err := s.trainedModel(ctx, id)
	if err != nil {
		return "", err
	}
	return s.signFile(ctx, m, name)
}

// Checkpoints lists every approved checkpoint of a job in step order, whatever its status, so a checkpoint
// from the middle of training can be picked from the loss curve (GPU-369). Every approved checkpoint stays
// in S3: the bucket has no expiry under jobs/ and nothing prunes old steps.
func (s *JobService) Checkpoints(ctx context.Context, id string) (model.CheckpointList, error) {
	if _, err := s.findJob(ctx, id); err != nil {
		return model.CheckpointList{}, err
	}
	rows, err := s.records.Checkpoints(ctx, id)
	if err != nil {
		return model.CheckpointList{}, upstream("read checkpoints", err)
	}
	out := model.CheckpointList{JobID: id, Checkpoints: make([]model.Checkpoint, 0, len(rows))}
	for _, c := range rows {
		out.Checkpoints = append(out.Checkpoints, model.Checkpoint{Generation: c.Generation, Step: c.Step,
			Format: c.Format, WorldSize: c.WorldSize, SizeBytes: c.SizeBytes, ApprovedAt: c.ApprovedAt})
	}
	return out, nil
}

// Checkpoint returns one approved checkpoint of a job with the files in its manifest (GPU-369).
func (s *JobService) Checkpoint(ctx context.Context, id string, generation int, step int64) (model.TrainedModel, error) {
	m, err := s.checkpoint(ctx, id, generation, step)
	return m.TrainedModel, err
}

// CheckpointFileURL signs a download of one file of an approved checkpoint; only names in its manifest are
// allowed.
func (s *JobService) CheckpointFileURL(ctx context.Context, id string, generation int, step int64, name string) (string, error) {
	if !safeName(name) {
		return "", invalid("invalid file name")
	}
	m, err := s.checkpoint(ctx, id, generation, step)
	if err != nil {
		return "", err
	}
	return s.signFile(ctx, m, name)
}

// findJob returns the listed job with this ID. A deleted job (GPU-196) is not listed: its rows stay in
// data.checkpoints but its files are gone from S3.
func (s *JobService) findJob(ctx context.Context, id string) (model.Job, error) {
	if !validJobID.MatchString(id) {
		return model.Job{}, invalid("invalid job id")
	}
	jobs, err := s.List(ctx)
	if err != nil {
		return model.Job{}, err
	}
	i := slices.IndexFunc(jobs, func(j model.Job) bool { return j.ID == id })
	if i < 0 {
		return model.Job{}, notFound("job not found")
	}
	return jobs[i], nil
}

func (s *JobService) trainedModel(ctx context.Context, id string) (trainedModel, error) {
	job, err := s.findJob(ctx, id)
	if err != nil {
		return trainedModel{}, err
	}
	if job.Status != model.StatusSucceeded {
		return trainedModel{}, &Error{Kind: KindConflict, Code: "NOT_FINISHED",
			Msg: "training has not finished (status " + string(job.Status) + ")"}
	}
	final, err := s.records.FinalCheckpoint(ctx, id)
	if err != nil {
		return trainedModel{}, upstream("read final checkpoint", err)
	}
	if final == nil {
		return trainedModel{}, notFound("no approved checkpoint")
	}
	return s.withFiles(ctx, id, *final)
}

func (s *JobService) checkpoint(ctx context.Context, id string, generation int, step int64) (trainedModel, error) {
	if generation < 1 || step < 0 {
		return trainedModel{}, invalid("invalid checkpoint")
	}
	if _, err := s.findJob(ctx, id); err != nil {
		return trainedModel{}, err
	}
	c, err := s.records.Checkpoint(ctx, id, generation, step)
	if err != nil {
		return trainedModel{}, upstream("read checkpoint", err)
	}
	if c == nil {
		return trainedModel{}, notFound("no approved checkpoint at this generation and step")
	}
	return s.withFiles(ctx, id, *c)
}

// withFiles reads the checkpoint's manifest.json for its file list. The manifest key must lie under the
// job's own jobs/<id>/ prefix, so a bad row can never sign another job's files.
func (s *JobService) withFiles(ctx context.Context, id string, c model.ApprovedCheckpoint) (trainedModel, error) {
	prefix, ok := strings.CutSuffix(c.ManifestKey, manifestName)
	if !ok || !strings.HasPrefix(prefix, "jobs/"+id+"/") {
		return trainedModel{}, upstream("read checkpoint", fmt.Errorf("manifest key %q is not under jobs/%s/", c.ManifestKey, id))
	}
	data, _, err := s.objects.Get(ctx, c.ManifestKey, maxMetadataBytes)
	if errors.Is(err, model.ErrNotFound) {
		return trainedModel{}, notFound("checkpoint manifest not found")
	}
	if err != nil {
		return trainedModel{}, upstream("get checkpoint manifest", err)
	}
	var man checkpointManifest
	if err := json.Unmarshal(data, &man); err != nil {
		return trainedModel{}, upstream("parse checkpoint manifest", err)
	}
	files := make([]model.ModelFile, 0, len(man.Files))
	for _, f := range man.Files {
		files = append(files, model.ModelFile{Name: f.Name, Size: f.SizeBytes, SHA256: f.SHA256})
	}
	return trainedModel{
		TrainedModel: model.TrainedModel{JobID: id, Generation: c.Generation, Step: c.Step, Format: c.Format,
			WorldSize: c.WorldSize, SizeBytes: c.SizeBytes, ApprovedAt: c.ApprovedAt, Files: files},
		prefix: prefix,
	}, nil
}

// signFile signs a download of one file listed in the checkpoint's manifest.
func (s *JobService) signFile(ctx context.Context, m trainedModel, name string) (string, error) {
	if !slices.ContainsFunc(m.Files, func(f model.ModelFile) bool { return f.Name == name }) {
		return "", notFound("file not in the checkpoint")
	}
	url, err := s.objects.Presign(ctx, m.prefix+name, name, ModelURLTTL)
	if err != nil {
		return "", upstream("sign checkpoint download", err)
	}
	return url, nil
}
