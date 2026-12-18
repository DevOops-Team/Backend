// Package handler is the HTTP layer (Gin): it parses requests, calls the service and maps
// service errors to status codes. Business rules live in internal/service.
package handler

import (
	"context"
	"github.com/DevOops-Team/Backend/internal/operator"

	"github.com/gin-gonic/gin"

	"github.com/DevOops-Team/Backend/internal/middleware"
	"github.com/DevOops-Team/Backend/internal/model"
	"github.com/DevOops-Team/Backend/internal/service"
)

// JobService is what the handlers need from internal/service.JobService.
type JobService interface {
	AdminIncidentLogs(context.Context, string) (model.IncidentLogs, error)
	AdminGPU(context.Context, string) (model.GPUOverview, error)
	TrainingIncidents(context.Context, string, string) (model.IncidentPage, error)
	AdminRecoveryJobs(context.Context, model.RecoveryJobQuery, string, string) (any, error)
	AdminIncidents(context.Context, model.IncidentQuery) (model.IncidentPage, error)
	Options() model.TrainingOptions
	Submit(ctx context.Context, spec model.SubmitSpec, src service.UploadSource) (model.CreatedJob, error)
	CreateUpload(ctx context.Context, req model.UploadRequest) (model.UploadTicket, error)
	List(ctx context.Context) ([]model.Job, error)
	Get(ctx context.Context, id string) (model.Job, error)
	Events(ctx context.Context, id string) ([]model.JobEvent, error)
	Loss(ctx context.Context, id string) (model.LossHistory, error)
	Timeline(ctx context.Context, id string) ([]model.TimelineEntry, error)
	Files(ctx context.Context, id string) ([]model.File, error)
	File(ctx context.Context, id, kind, name string) (model.FileContent, error)
	Model(ctx context.Context, id string) (model.TrainedModel, error)
	ModelFileURL(ctx context.Context, id, name string) (string, error)
	Checkpoints(ctx context.Context, id string) (model.CheckpointList, error)
	Checkpoint(ctx context.Context, id string, generation int, step int64) (model.TrainedModel, error)
	CheckpointFileURL(ctx context.Context, id string, generation int, step int64, name string) (string, error)
	Delete(ctx context.Context, id string) error
	Stop(ctx context.Context, id string) error
	Restart(ctx context.Context, id string) error
	RecoveryCriteria(ctx context.Context, id string) (model.RecoveryCriteria, error)
	AdminRecoveryCriteria(ctx context.Context) (model.AdminRecoveryCriteria, error)
	UpdateRecoveryCriterion(ctx context.Context, key, actor string, upd model.CriterionUpdate) (model.AdminCriterion, error)
}

// NewRouter wires middleware and routes. The API routes must match api/openapi.yaml
// (TestOpenAPISpecMatchesRoutes); the docs routes are not part of the API.
func NewRouter(jobs JobService, allowedOrigin string) *gin.Engine {
	return NewRouterWithHolds(jobs, allowedOrigin, HoldControl{})
}

func NewRouterWithHolds(jobs JobService, allowedOrigin string, holds HoldControl) *gin.Engine {
	return NewRouterWithOperator(jobs, allowedOrigin, holds, operator.Auth{Origin: allowedOrigin, Secure: true})
}

func NewRouterWithOperator(jobs JobService, allowedOrigin string, holds HoldControl, auth operator.Auth, statusSources ...ServiceStatusReader) *gin.Engine {
	r := gin.New()
	r.Use(middleware.Logger(), gin.Recovery(), middleware.CORS(allowedOrigin), auth.Guard)
	if err := r.SetTrustedProxies(nil); err != nil { // no proxy in front; ignore X-Forwarded-For
		panic(err)
	}

	r.POST("/api/auth/login", auth.Login)
	r.POST("/api/auth/register", auth.Register)
	r.GET("/api/auth/session", auth.Session)
	r.GET("/api/auth/operator-session", auth.OperatorSession)
	r.POST("/api/auth/logout", auth.Logout)
	r.GET("/api/admin/users", auth.ListAccounts)
	r.POST("/api/admin/users", auth.CreateManagedAccount)
	r.PATCH("/api/admin/users/:username", auth.UpdateManagedAccount)
	h := &jobHandler{jobs: jobs}
	r.GET("/healthz", healthz)
	r.GET("/api/service-status", serviceStatus(statusSources))
	r.GET("/api/training/options", h.options)
	r.POST("/api/uploads", h.createUpload)
	r.POST("/api/jobs", h.create)
	r.GET("/api/jobs", h.list)
	r.GET("/api/jobs/:id", h.get)
	r.DELETE("/api/jobs/:id", h.remove)
	r.POST("/api/jobs/:id/stop", h.stop)
	r.POST("/api/jobs/:id/restart", h.restart)
	r.GET("/api/jobs/:id/events", h.events)
	r.GET("/api/jobs/:id/loss", h.loss)
	r.GET("/api/jobs/:id/timeline", h.timeline)
	r.GET("/api/jobs/:id/recovery-criteria", h.recoveryCriteria)
	r.GET("/api/jobs/:id/incidents", h.trainingIncidents)
	r.GET("/api/admin/incidents", h.adminIncidents)
	r.GET("/api/admin/recovery-jobs", h.adminRecoveryJobs)
	r.GET("/api/admin/incidents/:eventId/logs", h.adminIncidentLogs)
	r.GET("/api/admin/gpus", h.adminGPU)
	r.GET("/api/admin/recovery-criteria", h.adminRecoveryCriteria)
	r.PATCH("/api/admin/recovery-criteria/:key", h.updateRecoveryCriterion)
	r.GET("/api/admin/holds/:eventId", holds.protect, holds.get)
	r.POST("/api/admin/holds/:eventId/requests", holds.protect, holds.request)
	r.GET("/api/jobs/:id/files", h.files)
	r.GET("/api/jobs/:id/files/:kind/:name", h.file)
	r.GET("/api/jobs/:id/model", h.model)
	r.GET("/api/jobs/:id/model/files/:name", h.modelFile)
	r.GET("/api/jobs/:id/checkpoints", h.checkpoints)
	r.GET("/api/jobs/:id/checkpoints/:generation/:step", h.checkpoint)
	r.GET("/api/jobs/:id/checkpoints/:generation/:step/download", h.checkpointDownload)
	r.GET("/api/jobs/:id/checkpoints/:generation/:step/files/:name", h.checkpointFile)

	r.GET("/openapi.yaml", openAPISpec)
	r.GET("/swagger/", swaggerUI)
	return r
}

// docsPaths are served next to the API but not documented in it.
var docsPaths = map[string]bool{"/openapi.yaml": true, "/swagger/": true}
