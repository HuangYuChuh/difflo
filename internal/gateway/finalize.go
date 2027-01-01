package gateway

import (
	"context"
	"fmt"
	"net/http"
	"strings"
)

// VideoFinalizer 只能以本地任务为来源。确认操作独立于创建和查询草稿。
type VideoFinalizer interface {
	FinalizeVideo(ctx context.Context, jobID string) (*JobRecord, error)
}

func ConfirmVideo(ctx context.Context, jobs JobService, id string, confirmed bool) (*JobRecord, error) {
	id = strings.TrimSpace(id)
	if id == "" || !confirmed {
		return nil, fmt.Errorf("%w: job_id and explicit confirmation of paid finalization are required", ErrInvalidRequest)
	}
	service, ok := jobs.(VideoFinalizer)
	if !ok {
		return nil, ErrServiceUnavailable
	}
	record, err := service.FinalizeVideo(ctx, id)
	if err != nil {
		return nil, err
	}
	if record == nil || record.JobID == "" || record.JobID == id {
		return nil, ErrServiceUnavailable
	}
	return CloneJobRecord(record), nil
}

func (s *Server) handleFinalizeVideo(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Confirm bool `json:"confirm"`
	}
	if err := decodeJSONBody(w, r, s.maxBodyBytes, &req, true); err != nil {
		writeDecodeError(w, err)
		return
	}
	rec, err := ConfirmVideo(r.Context(), s.jobs, r.PathValue("job_id"), req.Confirm)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, rec)
}
