package app

import (
	"context"
	"fmt"
	"strings"

	"github.com/HuangYuChuh/difflo/internal/adapter/gemini"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
)

// DoctorOptions 控制运行时健康检查的可选在线探活行为。
// 默认 Probe=false 时，Doctor 严格保持离线且零外部网络调用。
type DoctorOptions struct {
	Probe     bool
	AccountID string
}

// AccountProbeResult 记录单个账号执行零扣费连通性探活的脱敏结果。
type AccountProbeResult struct {
	AccountID  string   `json:"account_id"`
	Provider   string   `json:"provider"`
	Status     string   `json:"status"`
	Endpoint   string   `json:"endpoint,omitempty"`
	ModelCount int      `json:"model_count,omitempty"`
	Models     []string `json:"models,omitempty"`
	Error      string   `json:"error,omitempty"`
}

type geminiModelProber interface {
	ProbeModels(ctx context.Context, accountID string) (gemini.ProbeResult, error)
}

// DoctorWithOptions 执行运行时自检；仅当 opts.Probe 为 true 时才显式发起零扣费上游探活。
func (r *Runtime) DoctorWithOptions(ctx context.Context, opts DoctorOptions) (DoctorReport, error) {
	report, err := r.Doctor(ctx)
	if err != nil || !opts.Probe {
		return report, err
	}

	probes, probeErr := r.ProbeAccounts(ctx, opts.AccountID)
	report.Probes = probes
	if probeErr != nil {
		report.Ready = false
		report.Status = "degraded"
		report.Error = gateway.SanitizeMessage(probeErr.Error())
		return report, probeErr
	}
	return report, nil
}

// ProbeAccounts 对目标账号（或全部已启用账号）执行零扣费上游连通性与模型列表探活。
func (r *Runtime) ProbeAccounts(ctx context.Context, accountID string) ([]AccountProbeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if r == nil || r.Ledger == nil {
		return nil, gateway.ErrServiceUnavailable
	}

	snapshots, err := r.Ledger.Snapshot(ctx)
	if err != nil {
		return nil, err
	}
	accounts := r.reportAccounts(snapshots)
	targetID := strings.TrimSpace(accountID)

	selected := make([]domain.AccountState, 0, len(accounts))
	if targetID != "" {
		found := false
		for _, acc := range accounts {
			if acc.ID == targetID {
				selected = append(selected, acc)
				found = true
				break
			}
		}
		if !found {
			return []AccountProbeResult{}, fmt.Errorf("account %q not found", gateway.SanitizeMessage(targetID))
		}
	} else {
		for _, acc := range accounts {
			if acc.Enabled {
				selected = append(selected, acc)
			}
		}
	}

	results := make([]AccountProbeResult, 0, len(selected))
	var failedIDs []string

	for _, acc := range selected {
		adp := r.adaptersByName[acc.Provider]
		if adp == nil {
			results = append(results, AccountProbeResult{
				AccountID: gateway.SanitizeMessage(acc.ID),
				Provider:  gateway.SanitizeMessage(acc.Provider),
				Status:    "error",
				Error:     "provider adapter is disabled or not registered",
			})
			failedIDs = append(failedIDs, gateway.SanitizeMessage(acc.ID))
			continue
		}

		prober, ok := adp.(geminiModelProber)
		if !ok {
			if targetID != "" {
				results = append(results, AccountProbeResult{
					AccountID: gateway.SanitizeMessage(acc.ID),
					Provider:  gateway.SanitizeMessage(acc.Provider),
					Status:    "unsupported",
					Error:     fmt.Sprintf("provider %q does not support zero-credit model probing", gateway.SanitizeMessage(acc.Provider)),
				})
				failedIDs = append(failedIDs, gateway.SanitizeMessage(acc.ID))
				continue
			}
			results = append(results, AccountProbeResult{
				AccountID: gateway.SanitizeMessage(acc.ID),
				Provider:  gateway.SanitizeMessage(acc.Provider),
				Status:    "unsupported",
			})
			continue
		}

		probeRes, pErr := prober.ProbeModels(ctx, acc.ID)
		if pErr != nil {
			cleanErr := gateway.SanitizeMessage(pErr.Error())
			results = append(results, AccountProbeResult{
				AccountID: gateway.SanitizeMessage(acc.ID),
				Provider:  gateway.SanitizeMessage(acc.Provider),
				Status:    "error",
				Error:     cleanErr,
			})
			failedIDs = append(failedIDs, gateway.SanitizeMessage(acc.ID))
			continue
		}

		cleanModels := make([]string, 0, len(probeRes.Models))
		for _, m := range probeRes.Models {
			cleanModels = append(cleanModels, gateway.SanitizeMessage(m))
		}
		results = append(results, AccountProbeResult{
			AccountID:  gateway.SanitizeMessage(acc.ID),
			Provider:   gateway.SanitizeMessage(acc.Provider),
			Status:     "ok",
			Endpoint:   gateway.SanitizeMessage(probeRes.Endpoint),
			ModelCount: len(cleanModels),
			Models:     cleanModels,
		})
	}

	if len(failedIDs) > 0 {
		return results, fmt.Errorf("connectivity probe failed for account(s): %s", strings.Join(failedIDs, ", "))
	}
	return results, nil
}
