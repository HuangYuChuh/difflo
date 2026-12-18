package kling

import (
	"crypto/rand"
	"errors"
	"path/filepath"
	"testing"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/mcpclient"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func checkBinding(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestDeleteKeepsOriginalKlingIdentity(t *testing.T) {
	v := newTestStore(t)
	c, err := New(RegionCN, v, nil)
	checkBinding(t, err)
	account := t.Name()
	old := mcpclient.TokenBundle{Subject: vault.NewSecretString(rand.Text())}
	checkBinding(t, c.saveLogin(account, old))
	checkBinding(t, DeleteCredential(v, c.prefix+account))
	if _, err := c.auth.LoadTokenBundle(account); !errors.Is(err, mcpclient.ErrTokenMissing) {
		t.Fatal("没有删除授权", err)
	}
	if err := c.saveLogin(account, mcpclient.TokenBundle{Subject: vault.NewSecretString(rand.Text())}); err == nil {
		t.Fatal("不应将原账号交给新用户")
	}
	checkBinding(t, c.saveLogin(account, old))
}

func TestLegacyJournalRetainsReceiptWithoutClaimingCurrentIdentity(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.db")
	ctx := t.Context()
	j, err := OpenSubmitJournal(ctx, path)
	checkBinding(t, err)
	key := rand.Text()
	s := beginImage(t, j, key)
	paid := 24.0
	checkBinding(t, s.MarkSubmitted(ctx, s.TaskTraceID().String(), &paid))
	_, err = j.db.ExecContext(ctx, "ALTER TABLE kling_submit_journal DROP COLUMN binding_id")
	checkBinding(t, err)
	checkBinding(t, j.Close())
	reopened := openTestJournal(t, path)
	record, err := reopened.Lookup(ctx, RegionCN, t.Name(), key)
	checkBinding(t, err)
	if record.BindingID != "" || record.Credits == nil || *record.Credits != paid || record.TaskTraceID != s.TaskTraceID() {
		t.Fatal("升级旧日志应保留任务与费用，不得推测原始账号")
	}
}

func TestRebuiltVaultCannotInheritSubmittedWork(t *testing.T) {
	v := newTestStore(t)
	c, err := New(RegionCN, v, nil)
	checkBinding(t, err)
	original := v.BindingID(c.prefix, vault.NewSecretString(rand.Text()))
	p, err := NewProvider(t.Context(), Config{
		Accounts: map[string]AccountConfig{"studio": {Region: RegionCN}},
		Vault:    newTestStore(t), JournalPath: ":memory:",
	})
	checkBinding(t, err)
	t.Cleanup(func() { checkBinding(t, p.Close()) })
	key := rand.Text()
	trace, err := uuid.NewV7()
	checkBinding(t, err)
	s, err := p.journal.claim(t.Context(), RegionCN, "studio", key, "image_to_video", "kling-video-v3_0_turbo", trace, original)
	checkBinding(t, err)
	paid := 24.0
	checkBinding(t, s.MarkSubmitted(t.Context(), trace.String(), &paid))
	r, err := p.RestoreReceipt(t.Context(), "studio", key, nil)
	checkBinding(t, err)
	if r.BindingID != original || r.CreditCost != paid {
		t.Fatal("回执没有绑定提交时的身份和扣款")
	}
	replacement := newTestStore(t)
	login, err := New(RegionCN, replacement, nil)
	checkBinding(t, err)
	checkBinding(t, login.saveLogin("studio", mcpclient.TokenBundle{Subject: vault.NewSecretString(rand.Text())}))
	other, err := NewProvider(t.Context(), Config{
		Accounts: map[string]AccountConfig{"studio": {Region: RegionCN}}, Vault: replacement, JournalPath: ":memory:",
	})
	checkBinding(t, err)
	t.Cleanup(func() { checkBinding(t, other.Close()) })
	if _, err := other.Poll(t.Context(), r); !errors.Is(err, ErrJournalAffinity) {
		t.Fatal("更换凭据库后不能查询旧任务", err)
	}
	r.UpstreamJobID = "cn:" + rand.Text()
	if _, err := p.RestoreReceipt(t.Context(), "studio", key, &r); !errors.Is(err, ErrJournalAffinity) {
		t.Fatal("日志编号和回执编号不一致时必须拒绝查询", err)
	}
}
