package gateway

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
	"github.com/HuangYuChuh/difflo/internal/ledger"
)

func TestEngineJobServiceUnavailableAndErrorMapping(t *testing.T) {
	var nilSvc *EngineJobService
	if _, err := nilSvc.SubmitJob(context.Background(), domain.JobSpec{}); !errors.Is(err, ErrServiceUnavailable) {
		t.Fatalf("expected ErrServiceUnavailable from nil service, got %v", err)
	}
	if _, err := nilSvc.GetJob(context.Background(), "job-1"); !errors.Is(err, ErrServiceUnavailable) {
		t.Fatalf("expected ErrServiceUnavailable from GetJob, got %v", err)
	}
	if _, err := nilSvc.CancelJob(context.Background(), "job-1"); !errors.Is(err, ErrServiceUnavailable) {
		t.Fatalf("expected ErrServiceUnavailable from CancelJob, got %v", err)
	}
	if _, _, err := nilSvc.SubscribeJob(context.Background(), "job-1"); !errors.Is(err, ErrServiceUnavailable) {
		t.Fatalf("expected ErrServiceUnavailable from SubscribeJob, got %v", err)
	}

	mem := ledger.NewMemoryLedger()
	eng := engine.New(mem, map[string]adapter.ProviderAdapter{}, engine.Config{
		PollInterval: 5 * time.Millisecond,
	})
	defer func() { _ = eng.Close(context.Background()) }()

	svc := NewEngineJobService(eng)

	if _, err := svc.SubmitJob(context.Background(), domain.JobSpec{Kind: domain.MediaImage}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("expected ErrInvalidRequest for missing prompt, got %v", err)
	}
	if _, err := svc.GetJob(context.Background(), "missing-job"); !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("expected ErrJobNotFound, got %v", err)
	}
	if _, err := svc.CancelJob(context.Background(), "missing-job"); !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("expected ErrJobNotFound on cancel, got %v", err)
	}
	if _, _, err := svc.SubscribeJob(context.Background(), "missing-job"); !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("expected ErrJobNotFound on subscribe, got %v", err)
	}
}
