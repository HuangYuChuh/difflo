package kling

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/mcpclient"
	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const ProviderName = "kling"

type AccountConfig struct {
	Region              Region
	PreferWatermarkFree *bool
}

type Config struct {
	Accounts    map[string]AccountConfig
	Vault       vault.Vault
	Assets      staging.AssetStore
	JournalPath string
	BypassProxy *bool
}

type accountClient struct {
	*Client
	watermarkFree bool
}

type Provider struct {
	accounts map[string]accountClient
	assets   staging.AssetStore
	journal  *SubmitJournal
}

var _ adapter.ProviderAdapter = (*Provider)(nil)

func NewProvider(ctx context.Context, cfg Config) (*Provider, error) {
	p := &Provider{accounts: make(map[string]accountClient), assets: cfg.Assets}
	for account, a := range cfg.Accounts {
		if err := a.Region.ValidateAccount(account); err != nil {
			return nil, err
		}
		create := New
		if a.Region.GenerationReady() {
			create = NewGenerationClient
		}
		client, err := create(a.Region, cfg.Vault, cfg.BypassProxy)
		if err != nil {
			return nil, err
		}
		client.binding, err = client.accountBinding(account)
		if err != nil {
			return nil, err
		}
		p.accounts[account] = accountClient{
			Client:        client,
			watermarkFree: a.PreferWatermarkFree == nil || *a.PreferWatermarkFree,
		}
	}
	journal, err := OpenSubmitJournal(ctx, cfg.JournalPath)
	if err != nil {
		return nil, err
	}
	p.journal = journal
	return p, nil
}

func (p *Provider) Name() string                { return ProviderName }
func (p *Provider) Channel() domain.ChannelKind { return domain.ChannelOfficialMCP }
func (p *Provider) Close() error                { return p.journal.Close() }

// 可灵官方要求视频在提交后和两次查询之间至少等待 15 秒。
func (*Provider) MinPollInterval(kind domain.MediaKind) time.Duration {
	return minPollInterval(kind)
}

func minPollInterval(kind domain.MediaKind) time.Duration {
	if kind == domain.MediaVideo {
		return 15 * time.Second
	}
	return 5 * time.Second
}

// BindingID 在同一区域内按真实身份合并账号。无授权的名称不参与身份合并。
func (p *Provider) BindingID(account string) string {
	c := p.accounts[account]
	if c.binding == "" {
		return string(c.region) + ":unbound:" + account
	}
	return string(c.region) + ":" + c.binding
}

func (p *Provider) Capabilities() domain.CapabilitySet {
	return domain.CapabilitySet{
		MediaKinds:    []domain.MediaKind{domain.MediaImage, domain.MediaVideo, domain.MediaAudio},
		MaxReferences: 15,
	}
}

func (p *Provider) account(id string) (accountClient, error) {
	c, ok := p.accounts[id]
	if !ok {
		return accountClient{}, fmt.Errorf("%w: kling account not configured", adapter.ErrCandidateIneligible)
	}
	return c, nil
}

func (p *Provider) Quota(ctx context.Context, account string) (adapter.QuotaSnapshot, error) {
	c, err := p.account(account)
	if err != nil {
		return adapter.QuotaSnapshot{}, err
	}
	b, err := c.accessFor(ctx, account, "account.credit.read")
	if err != nil {
		return adapter.QuotaSnapshot{}, err
	}
	balance, err := c.balance(ctx, account, b)
	if err != nil {
		return adapter.QuotaSnapshot{}, err
	}
	return adapter.QuotaSnapshot{
		AccountID: account,
		Buckets: []domain.CreditBucket{{
			Kind: domain.BucketMonthlySub, Remaining: balance, KnownExact: true,
		}},
	}, nil
}

func (c accountClient) balance(ctx context.Context, account string, b authorization) (float64, error) {
	raw, err := b.remote.CallTool(ctx, account, b.AccessToken, "query_membership_and_credits", nil)
	if err != nil {
		var h *mcpclient.HTTPError
		if errors.As(err, &h) && h.StatusCode == http.StatusForbidden {
			return 0, adapter.ErrQuotaUnsupported
		}
		return 0, err
	}
	var credit credits
	if err := json.Unmarshal(raw, &credit); err != nil || credit.Remaining == nil || *credit.Remaining < 0 ||
		credit.ID <= 0 || strconv.FormatInt(credit.ID, 10) != b.Subject.Expose() {
		return 0, errors.New("kling: invalid credit balance or changed account")
	}
	return *credit.Remaining, nil
}
