package repository

import (
	"context"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/DevOops-Team/Backend/internal/model"
)

const recoveryJobBatchSize = 100

type recoveryIncidentGroup struct {
	summary model.RecoveryJob
	events  []model.IncidentEvent
	causes  map[string]bool
}

func incidentState(e model.IncidentEvent) string {
	switch {
	case e.CurrentRecoveryState != "":
		return e.CurrentRecoveryState
	case e.RecoveryState != "":
		return e.RecoveryState
	case e.Type == "recovery.held":
		return "HOLD"
	case e.Type == "recovery.completed":
		return "RECOVERED"
	default:
		return e.Phase
	}
}

func isRecoveryCancellation(e model.IncidentEvent) bool {
	return e.Type == "job.cancelled" || e.Reason == "user_cancelled_before_placement"
}

func isRecoveryStop(e model.IncidentEvent) bool {
	reason := e.Reason
	if reason == "" {
		reason = e.Message
	}
	return isRecoveryCancellation(e) || e.Type == "job.stopped" ||
		e.Type == "recovery.decided" && (strings.HasPrefix(reason, "user_stop") ||
			slices.Contains([]string{"stop_execution_identity_mismatch", "stop_recovery_identity_changed", "stop_requires_worker_cluster", "stop_intent_or_identity_unverified"}, reason))
}

func isRecoveryReference(e model.IncidentEvent) bool {
	return e.Type != "job.completed" && !isRecoveryStop(e) &&
		(slices.Contains([]string{"IGNORED", "STALE", "OBSERVED"}, incidentState(e)) ||
			e.SuggestedAction == "none" && e.Category == "site")
}

func recoveryStatus(e model.IncidentEvent) string {
	state := incidentState(e)
	switch {
	case isRecoveryStop(e) || e.Type == "job.completed":
		return "inactive"
	case strings.HasPrefix(e.Type, "recovery.") && (state == "RECOVERED" || state == "COMPLETED"):
		return "recovered"
	case state == "REJECTED" || e.SuggestedAction == "refuse" || slices.Contains([]string{"IGNORED", "STALE", "OBSERVED"}, state):
		return "inactive"
	case e.SuggestedAction == "hold" || e.Type == "fault.held":
		return "attention"
	case strings.HasPrefix(e.Type, "recovery.") && slices.Contains([]string{"RECEIVED", "CLAIMED", "FENCED", "REQUESTED", "SUBMITTED", "GENERATION_ADVANCED", "WAITING_FOR_STOP", "OLD_RUN_STOPPED", "NEW_RUN_SUBMITTED", "RESUMING", "RESUME"}, state):
		return "running"
	default:
		return "attention"
	}
}

func generation(e model.IncidentEvent) int {
	if e.Generation != nil {
		return *e.Generation
	}
	return 0
}

func incidentCause(e model.IncidentEvent) string {
	switch {
	case strings.HasPrefix(e.InitFailureCode, "init_s3_"):
		return "storage"
	case e.InitFailureCode == "init_config_mismatch" || e.InitFailureCode == "init_invalid_config" || e.Reason == "config_mismatch":
		return "app"
	case e.VPNIncident || e.Reason == "vpn_management_path_down":
		return "network"
	}
	for _, field := range []string{e.Category, e.Source} {
		switch field {
		case "gpu":
			return "gpu"
		case "network", "vpn":
			return "network"
		case "storage", "s3":
			return "storage"
		case "app", "config", "training":
			return "app"
		}
	}
	if e.Category == "infra" || e.Category == "node" || e.Source == "node" {
		return "infra"
	}
	return ""
}

func recoveryEventOrder(a, b model.IncidentEvent) int {
	if order := a.Time.Compare(b.Time); order != 0 {
		return order
	}
	return strings.Compare(a.ID, b.ID)
}

func coveredByReference(event model.IncidentEvent, refs []model.IncidentEvent) bool {
	for _, ref := range refs {
		if event.Cluster != ref.Cluster || generation(event) != generation(ref) ||
			(event.Generation == nil) != (ref.Generation == nil) || ref.Time.Before(event.Time) {
			continue
		}
		for _, id := range []string{ref.RecoveryID, ref.SourceEventID, ref.FaultEventID} {
			if id != "" && (id == event.ID || id == event.RecoveryID) {
				return true
			}
		}
	}
	return false
}

func currentRecoveryEvent(events []model.IncidentEvent) model.IncidentEvent {
	var refs, relevant, fallback []model.IncidentEvent
	for _, e := range events {
		if isRecoveryReference(e) && strings.HasPrefix(e.Type, "recovery.") {
			refs = append(refs, e)
		}
	}
	for _, e := range events {
		if e.Type == "fault.injected" {
			continue
		}
		fallback = append(fallback, e)
		if isRecoveryReference(e) || coveredByReference(e, refs) && incidentState(e) != "RECOVERED" && incidentState(e) != "COMPLETED" {
			continue
		}
		if strings.HasPrefix(e.Type, "fault.") || strings.HasPrefix(e.Type, "recovery.") ||
			slices.Contains([]string{"job.failed", "job.init_failed", "job.cancelled", "job.stopped", "job.completed"}, e.Type) {
			relevant = append(relevant, e)
		}
	}
	candidates := relevant
	if len(candidates) == 0 {
		candidates = fallback
	}
	if len(candidates) == 0 {
		candidates = events
	}
	current := candidates[0]
	for _, e := range candidates[1:] {
		if generation(e) >= generation(current) {
			current = e
		}
	}
	if current.JobID != "" && current.Generation != nil && recoveryStatus(current) == "recovered" {
		for i := len(candidates) - 1; i >= 0; i-- {
			if generation(candidates[i]) == generation(current) && isRecoveryCancellation(candidates[i]) {
				return candidates[i]
			}
		}
	}
	return current
}

// Unassigned events only share a group when an explicit link matches within the same cluster.
func recoveryKeys(events []model.IncidentEvent) []string {
	parents := make([]int, len(events))
	for i := range parents {
		parents[i] = i
	}
	root := func(i int) int {
		for parents[i] != i {
			parents[i] = parents[parents[i]]
			i = parents[i]
		}
		return i
	}
	type linkKey struct{ cluster, token string }
	seen := map[linkKey]int{}
	for i, e := range events {
		if e.JobID != "" || e.Cluster == "" {
			continue
		}
		link := func(kind, value string) {
			if value == "" || len(value) > 512 || strings.TrimSpace(value) != value {
				return
			}
			key := linkKey{e.Cluster, kind + ":" + value}
			if prior, ok := seen[key]; ok {
				a, b := root(i), root(prior)
				parents[max(a, b)] = min(a, b)
			} else {
				seen[key] = i
			}
		}
		link("event", e.ID)
		link("event", e.SourceEventID)
		link("event", e.FaultEventID)
		link("recovery", e.RecoveryID)
		if strings.HasPrefix(e.Type, "recovery.") {
			link("event", e.RecoveryID)
		}
		link("dedup", e.DedupKey)
	}
	keys := make([]string, len(events))
	for i, e := range events {
		keys[i] = "event:" + events[root(i)].ID
		if e.JobID != "" {
			keys[i] = "job:" + e.JobID
		}
	}
	return keys
}

func groupRecoveryIncidents(events []model.IncidentEvent) []recoveryIncidentGroup {
	slices.SortFunc(events, recoveryEventOrder)
	keys := recoveryKeys(events)
	byKey := map[string][]model.IncidentEvent{}
	for i, e := range events {
		byKey[keys[i]] = append(byKey[keys[i]], e)
	}
	var result []recoveryIncidentGroup
	for key, history := range byKey {
		if !slices.ContainsFunc(history, func(e model.IncidentEvent) bool {
			return strings.HasPrefix(e.Type, "fault.") || strings.HasPrefix(e.Type, "recovery.") ||
				slices.Contains([]string{"job.failed", "job.init_failed", "job.cancelled", "job.stopped"}, e.Type)
		}) {
			continue
		}
		current := currentRecoveryEvent(history)
		causes := map[string]bool{}
		for _, e := range history {
			if cause := incidentCause(e); cause != "" {
				causes[cause] = true
			}
		}
		result = append(result, recoveryIncidentGroup{
			summary: model.RecoveryJob{Key: key, JobID: current.JobID, Current: current, Status: recoveryStatus(current)},
			events:  history, causes: causes,
		})
	}
	sort.Slice(result, func(i, j int) bool {
		a, b := result[i], result[j]
		if !a.events[len(a.events)-1].Time.Equal(b.events[len(b.events)-1].Time) {
			return a.events[len(a.events)-1].Time.After(b.events[len(b.events)-1].Time)
		}
		return a.summary.Key < b.summary.Key
	})
	return result
}

func (r *JobRecords) recoveryIndex(ctx context.Context) ([]recoveryIncidentGroup, error) {
	r.recoveryMu.Lock()
	defer r.recoveryMu.Unlock()
	if time.Now().Before(r.recoveryUntil) {
		return r.recoveryGroups, nil
	}
	events, err := r.Incidents(ctx, model.IncidentQuery{IncludeLifecycle: true})
	if err != nil {
		return nil, err
	}
	r.recoveryGroups = groupRecoveryIncidents(events)
	r.recoveryUntil = time.Now().Add(20 * time.Second)
	return r.recoveryGroups, nil
}

func matchesRecoveryJob(g recoveryIncidentGroup, q model.RecoveryJobQuery) bool {
	if !strings.Contains(g.summary.JobID, q.JobID) {
		return false
	}
	if q.Cause == "unknown" && len(g.causes) != 0 || q.Cause != "" && q.Cause != "unknown" && !g.causes[q.Cause] {
		return false
	}
	return slices.ContainsFunc(g.events, func(e model.IncidentEvent) bool {
		cluster := q.Cluster
		locationMatches := cluster == "" || cluster == "__unrecorded__" && e.Cluster == "" || e.Cluster == cluster
		return locationMatches && (q.From.IsZero() || !e.Time.Before(q.From)) && (q.Until.IsZero() || !e.Time.After(q.Until))
	})
}

func (r *JobRecords) RecoveryJobs(ctx context.Context, q model.RecoveryJobQuery) (model.RecoveryJobPage, error) {
	out := model.RecoveryJobPage{Jobs: make([]model.RecoveryJob, 0, recoveryJobBatchSize)}
	index, err := r.recoveryIndex(ctx)
	if err != nil {
		return out, err
	}
	offset := q.Offset
	for _, g := range index {
		if (q.Status != "" && q.Status != "all" && q.Status != g.summary.Status) || !matchesRecoveryJob(g, q) {
			continue
		}
		if offset > 0 {
			offset--
			continue
		}
		out.Jobs = append(out.Jobs, g.summary)
		if len(out.Jobs) == recoveryJobBatchSize {
			break
		}
	}
	return out, nil
}

func (r *JobRecords) RecoveryCounts(ctx context.Context, q model.RecoveryJobQuery) (model.RecoveryJobCounts, error) {
	out := model.RecoveryJobCounts{Counts: map[string]int{"all": 0, "attention": 0, "running": 0, "recovered": 0, "inactive": 0}}
	index, err := r.recoveryIndex(ctx)
	if err != nil {
		return out, err
	}
	for _, g := range index {
		if matchesRecoveryJob(g, q) {
			out.Counts["all"]++
			out.Counts[g.summary.Status]++
		}
	}
	return out, nil
}

func (r *JobRecords) RecoveryHistory(ctx context.Context, key string) (model.IncidentPage, error) {
	index, err := r.recoveryIndex(ctx)
	if err != nil {
		return model.IncidentPage{}, err
	}
	for _, g := range index {
		if g.summary.Key == key {
			items := slices.Clone(g.events)
			deadline, cancel := context.WithTimeout(ctx, queryTimeout)
			defer cancel()
			r.attachIncidentRaw(deadline, items)
			r.attachIncidentPlacements(deadline, items)
			return model.IncidentPage{Items: items}, nil
		}
	}
	return model.IncidentPage{}, model.ErrNotFound
}
