package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/DevOops-Team/Backend/internal/model"
)

type interruptionSnapshot struct {
	ObservedAt          string `json:"observedAt"`
	StateVersion        int64  `json:"stateVersion"`
	ServiceInterruption struct {
		Kind    string `json:"kind"`
		Blocked *bool  `json:"blocked"`
	} `json:"serviceInterruption"`
}

func aggregateServiceStatus(raws [][]byte, now time.Time) (model.ServiceStatus, error) {
	result := model.ServiceStatus{State: "available", ProjectionFresh: true, ObservedAt: now.UTC().Format(time.RFC3339), Message: "서비스를 이용할 수 있습니다."}
	for _, raw := range raws {
		var snapshot interruptionSnapshot
		if json.Unmarshal(raw, &snapshot) != nil || snapshot.ServiceInterruption.Kind != "vpn" || snapshot.ServiceInterruption.Blocked == nil || snapshot.StateVersion < 1 {
			return model.ServiceStatus{}, ErrHoldProjectionUnavailable
		}
		observed, err := time.Parse(time.RFC3339, snapshot.ObservedAt)
		if err != nil || observed.After(now.Add(30*time.Second)) {
			return model.ServiceStatus{}, ErrHoldProjectionUnavailable
		}
		if *snapshot.ServiceInterruption.Blocked {
			result.Blocked = true
			result.State = "vpn_recovering"
			result.Message = "VPN 연결 장애로 학습 서비스를 복구하고 있습니다. 복구가 확인되면 자동으로 이용을 재개합니다."
			// A stale active outage never becomes a healthy service by timeout.
			if now.Sub(observed) > 90*time.Second {
				result.ProjectionFresh = false
			}
		}
	}
	return result, nil
}

func (r *JobRecords) ReadServiceStatus(ctx context.Context) (model.ServiceStatus, error) {
	if r.pool == nil {
		return model.ServiceStatus{}, ErrHoldProjectionUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	rows, err := r.pool.Query(ctx, `SELECT snapshot FROM data.v_recovery_hold_state WHERE snapshot->'serviceInterruption'->>'kind'='vpn'`)
	if err != nil {
		return model.ServiceStatus{}, fmt.Errorf("%w: service status view", ErrHoldProjectionUnavailable)
	}
	defer rows.Close()
	var snapshots [][]byte
	for rows.Next() {
		var raw []byte
		if err = rows.Scan(&raw); err != nil {
			return model.ServiceStatus{}, ErrHoldProjectionUnavailable
		}
		snapshots = append(snapshots, raw)
	}
	if rows.Err() != nil {
		return model.ServiceStatus{}, ErrHoldProjectionUnavailable
	}
	return aggregateServiceStatus(snapshots, time.Now())
}
