package kling

import (
	"errors"
	"testing"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/staging"
)

func TestExtendedReviewRegressionsFailClosedScopePartialUpdateAndAudioValidation(t *testing.T) {
	t.Parallel()
	vaultStore := newTestStore(t)
	cdnHost := joinLabels("p2-fdl", "klingai", "com")
	harness := newExtendedMockHarness(standardExtendedToolSchemas())

	p, err := NewProvider(t.Context(), Config{
		Accounts: map[string]AccountConfig{
			"empty-scope": {Region: RegionCN},
			"gen-acc":     {Region: RegionCN},
		},
		Vault:       vaultStore,
		JournalPath: ":memory:",
		Transport:   harness.mcpTransport(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	// Empty Scope + empty RequestedScope must fail closed even on read-only extended tools.
	saveExtendedGrant(t, vaultStore, RegionCN, "empty-scope", "66001", "", "")
	if _, err := p.ListElements(t.Context(), "empty-scope"); !errors.Is(err, ErrAuthorizationRequired) {
		t.Fatalf("expected fail-closed ErrAuthorizationRequired when both Scope and RequestedScope are empty, got %v", err)
	}

	// element_update with partial secondary resource (without resending cover) succeeds, while element_create still requires cover.
	saveExtendedGrant(t, vaultStore, RegionCN, "gen-acc", "66002", GenerationScopes, GenerationScopes)
	partialRes := &ElementResource{
		Secondary: []ElementSecondaryInput{
			{Name: "angle2", InputType: "URL", URL: buildTestURL("https", cdnHost, "/angle2.png")},
		},
	}
	if _, err := p.CreateElement(t.Context(), "gen-acc", ElementUpsertParams{
		Name:     "MissingCover",
		Resource: partialRes,
	}); !errors.Is(err, adapter.ErrInvalidSpec) {
		t.Fatalf("expected element_create without cover to fail with ErrInvalidSpec, got %v", err)
	}
	if _, err := p.UpdateElement(t.Context(), "gen-acc", ElementUpsertParams{
		ID:       "el-partial-1",
		Resource: partialRes,
	}); err != nil {
		t.Fatalf("expected element_update partial secondary update to succeed, got %v", err)
	}

	// validateExtendedReference must reject empty or forged audio bytes before file_upload.
	if err := validateExtendedReference(staging.AssetData{
		Meta: staging.AssetMeta{MimeType: staging.MimeMP3, SizeBytes: 0},
		Data: nil,
	}); !errors.Is(err, staging.ErrEmptyAsset) {
		t.Fatalf("expected ErrEmptyAsset for empty audio asset, got %v", err)
	}
	if err := validateExtendedReference(staging.AssetData{
		Meta: staging.AssetMeta{MimeType: staging.MimeMP3, SizeBytes: 12},
		Data: []byte("not-mp3-data"),
	}); !errors.Is(err, staging.ErrUnsupportedFormat) {
		t.Fatalf("expected ErrUnsupportedFormat for forged audio bytes, got %v", err)
	}
}
