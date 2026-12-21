package mcp

import (
	"encoding/json"
	"testing"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

func TestGenerateImageOutputMarshalsAccounting(t *testing.T) {
	t.Parallel()
	amt := 0.0
	out := GenerateImageOutput{
		JobID:    "job-zero",
		Kind:     domain.MediaImage,
		Provider: "kling",
		Phase:    domain.PhaseSucceeded,
		Accounting: &domain.CreditAccounting{
			Status: domain.CreditOfficial,
			Amount: &amt,
			Source: "receipt_credits_consumed",
		},
	}
	raw, err := json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	var decoded GenerateImageOutput
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.Accounting == nil || decoded.Accounting.Status != domain.CreditOfficial || decoded.Accounting.Amount == nil || *decoded.Accounting.Amount != 0 {
		t.Fatalf("MCP 返回未保留官方零积分状态: %+v", decoded.Accounting)
	}
}
