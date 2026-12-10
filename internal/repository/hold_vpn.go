package repository

import (
	"github.com/DevOops-Team/Backend/internal/model"
	"time"
)

func vpnHold(s model.HoldStatus) bool {
	return s.ServiceInterruption != nil && s.ServiceInterruption.Kind == "vpn"
}

// The snapshot is read from PostgreSQL, not from DynamoDB and not inferred from
// a button click. consumed means the query completed, not that learning resumed.
func vpnRequestStatus(r *model.VPNRecheck, now time.Time) *model.HoldRequestStatus {
	if r == nil || r.RequestID == "" || r.ExpiresAt <= 0 {
		return nil
	}
	s := &model.HoldRequestStatus{ID: r.RequestID, Action: model.HoldVPN, Handler: "controller", ResultCode: r.ResultCode}
	switch {
	case r.Pending && r.ExpiresAt > now.Unix():
		s.State = "accepted"
	case r.Pending || r.ResultCode == "request_expired":
		s.State = "expired"
	default:
		switch r.ResultCode {
		case "published", "still_down", "lookup_failed", "no_evidence", "execution_inactive", "cancelled", "superseded":
			s.State = "consumed"
		default:
			s.State = "rejected"
		}
	}
	s.Outcome = s.State
	s.Retryable = s.State == "expired" || (s.State == "consumed" && (r.ResultCode == "still_down" || r.ResultCode == "lookup_failed" || r.ResultCode == "no_evidence"))
	return s
}
