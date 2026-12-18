// Command api is the DevOops training backend.
//
// It takes a multipart job submission from the frontend (settings + a Hugging Face model folder +
// jsonl training data), streams the files to S3, writes config.json and jobset.json, creates the
// fencing item and submits the JobSet to the management cluster, where Kueue · MultiKueue and the
// dispatcher send it to an EKS worker. It reports job.submitted to Kafka; the collector stores every
// job.lifecycle event in the data database, which the backend reads for the screens' status, progress
// and timeline.
//
// main only wires dependencies: config → repository → service → handler.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/gin-gonic/gin"

	"github.com/DevOops-Team/Backend/internal/config"
	"github.com/DevOops-Team/Backend/internal/handler"
	"github.com/DevOops-Team/Backend/internal/model"
	"github.com/DevOops-Team/Backend/internal/operator"
	"github.com/DevOops-Team/Backend/internal/repository"
	"github.com/DevOops-Team/Backend/internal/service"
	"github.com/DevOops-Team/Backend/internal/service/timeline"
	"github.com/DevOops-Team/Backend/internal/settings"
)

func main() {
	if err := run(); err != nil {
		slog.Error("server stopped", "err", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load(os.Getenv)
	if err != nil {
		return err
	}

	jobSettings, err := settings.Load(cfg.SettingsPath)
	if err != nil {
		return err
	}
	jobSettings = jobSettings.WithImages(cfg.TrainerImage, cfg.CheckpointImage)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(cfg.Region))
	if err != nil {
		return err
	}
	kube, err := repository.NewKube(cfg.Kubeconfig, cfg.KubeContext, cfg.Namespace)
	if err != nil {
		return err
	}
	db := dynamodb.NewFromConfig(awsCfg)
	lifecycle, err := repository.NewLifecycle(cfg.KafkaBootstrap, cfg.KafkaTopic)
	if err != nil {
		return err
	}
	defer lifecycle.Close()
	timelineStore := repository.NewTimeline(500)
	records, err := repository.NewJobRecords(ctx, cfg.DatabaseHost)
	if err != nil {
		return err
	}
	defer records.Close()

	var incidentLogs service.IncidentLogReader
	if cfg.LokiURL != "" {
		loki, err := repository.NewIncidentLogs(cfg.LokiURL)
		if err != nil {
			return err
		}
		incidentLogs = loki
	}
	fencing := repository.NewFencing(db, cfg.FencingTable)
	var criteriaFlags service.CriteriaFlags
	if flags, err := repository.NewFlags(cfg.UnleashURL, cfg.UnleashToken); err != nil {
		return err
	} else if flags != nil {
		defer flags.Close()
		criteriaFlags = flags
	}
	var criteriaAdmin service.CriteriaAdmin
	if admin := repository.NewUnleashAdmin(cfg.UnleashAdminURL, cfg.UnleashAdminToken); admin != nil {
		criteriaAdmin = admin // a nil *UnleashAdmin in the interface would not read as nil
	}
	jobs := service.NewJobService(service.Config{
		UnleashUIURL:   cfg.UnleashUIURL,
		Namespace:      cfg.Namespace,
		Region:         cfg.Region,
		Bucket:         cfg.Bucket,
		FencingTable:   cfg.FencingTable,
		KafkaBootstrap: cfg.KafkaBootstrap,
		KafkaTopic:     cfg.KafkaTopic,
		Settings:       jobSettings,
		NewID:          newID,
	}, service.Deps{
		IncidentLogs: incidentLogs,
		GPUInventory: repository.NewGPUInventory(cfg.GPUMetricsURL, cfg.GPUClusters),
		Objects:      repository.NewObjects(s3.NewFromConfig(awsCfg), cfg.Bucket),
		Scheduler:    kube,
		Records:      records,
		Fencing:      fencing,
		Lifecycle:    lifecycle,
		Events:       timelineStore,
		Record:       timelineStore,
		Loss:         repository.NewLossMetrics(cfg.GPUMetricsURL),
		// ADR-55: same Unleash flags as the recovery controller, and the criteria its recoveries froze
		CriteriaFlags:   criteriaFlags,
		CriteriaRecords: repository.NewRecoveryDiagnostics(db, cfg.FencingTable, cfg.RecoveryTable),
		CriteriaAdmin:   criteriaAdmin, // GPU-438
	})

	// Management-cluster steps (Kueue quota, MultiKueue dispatch, finish) for the job timeline.
	go timeline.NewTracker(kube, timelineStore, model.ManagerCluster).Run(ctx, cfg.TimelinePoll)

	var holds handler.HoldControl
	if cfg.HoldControlsEnabled {
		holds = handler.HoldControl{Diagnostics: repository.NewRecoveryDiagnostics(db, cfg.FencingTable, cfg.RecoveryTable), Service: repository.NewHolds(records, lifecycle, cfg.HoldEvidenceTopic, cfg.HoldOperatorToken),
			Token: cfg.HoldOperatorToken, Actor: cfg.HoldOperatorActor}
	}

	auth := operator.Auth{Origin: cfg.AllowedOrigin, Secure: true}
	if dsn := os.Getenv("OPERATOR_DATABASE_URL"); dsn != "" {
		authDB, err := operator.Open(ctx, dsn)
		if err != nil {
			return err
		}
		defer authDB.Close()
		auth.Store = authDB
	}
	// Insecure cookies are permitted only for explicitly configured loopback development.
	if os.Getenv("OPERATOR_COOKIE_INSECURE") == "true" {
		if cfg.AllowedOrigin != "http://localhost:5173" && cfg.AllowedOrigin != "http://127.0.0.1:5173" {
			return errors.New("insecure operator cookies require a loopback development origin")
		}
		auth.Secure = false
	}
	gin.SetMode(gin.ReleaseMode)
	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           handler.NewRouterWithOperator(jobs, cfg.AllowedOrigin, holds, auth, records),
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdown); err != nil {
			slog.Warn("shutdown", "err", err)
		}
	}()

	slog.Info("listening", "addr", srv.Addr, "bucket", cfg.Bucket, "namespace", cfg.Namespace,
		"trainer", jobSettings.Images.Trainer, "checkpoint", jobSettings.Images.Checkpoint, "kafka", cfg.KafkaBootstrap,
		"database", cfg.DatabaseHost)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// newID returns 8 lowercase hex chars: short, and valid in Kubernetes names and S3 keys.
func newID() string {
	b := make([]byte, 4)
	_, _ = rand.Read(b) // crypto/rand.Read never returns an error
	return hex.EncodeToString(b)
}
