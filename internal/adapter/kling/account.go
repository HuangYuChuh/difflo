package kling

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/HuangYuChuh/difflo/internal/mcpclient"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

// Report 只向命令行返回账号摘要，不暴露上游用户编号和凭据。
type Report struct {
	CanGenerate      bool                  `json:"can_generate"`
	Region           Region                `json:"region"`
	Account          string                `json:"account"`
	MembershipType   string                `json:"membership_type"`
	AvailableCredits float64               `json:"available_credits"`
	ModelCount       int                   `json:"model_count"`
	AvailableModels  map[string]ToolModels `json:"available_models"`
	DuplicateLogins  []string              `json:"duplicate_logins,omitempty"`
}

// ToolModels 只保留本次登录可见的模型名称，默认值由可灵按账号指定。
type ToolModels struct {
	DefaultModel string   `json:"default_model,omitempty"`
	Models       []string `json:"models"`
}

type identity struct {
	User struct {
		ID int64 `json:"userId"`
	} `json:"user"`
	Models ModelCatalog `json:"availableModels"`
}

func (id identity) catalog() (map[string]ToolModels, int) {
	catalog := make(map[string]ToolModels, len(id.Models))
	models := make(map[string]struct{})
	for name, tool := range id.Models {
		entry := ToolModels{DefaultModel: tool.Default, Models: make([]string, 0, len(tool.Models))}
		for _, model := range tool.Models {
			if model.Name != "" {
				entry.Models = append(entry.Models, model.Name)
				models[model.Name] = struct{}{}
			}
		}
		catalog[name] = entry
	}
	return catalog, len(models)
}

type credits struct {
	ID        int64    `json:"userId"`
	Plan      string   `json:"membershipType"`
	Remaining *float64 `json:"availableRemainCredits"`
}

func (c *Client) inspect(ctx context.Context, account string, token vault.SecretString) (Report, string, error) {
	read := func(tool string, dst any) error {
		raw, err := c.mcp.CallTool(ctx, account, token, tool, map[string]any{})
		if err != nil {
			return fmt.Errorf("kling: %s: %w", tool, err)
		}
		if err := json.Unmarshal(raw, dst); err != nil {
			return fmt.Errorf("kling: invalid %s response: %w", tool, err)
		}
		return nil
	}
	var id identity
	if err := read("who_am_i", &id); err != nil {
		return Report{}, "", atLoginStage("who_am_i", err)
	}
	if id.User.ID <= 0 || id.Models == nil {
		return Report{}, "", atLoginStage("who_am_i", errors.New("missing identity or model catalog"))
	}
	var balance credits
	if err := read("query_membership_and_credits", &balance); err != nil {
		return Report{}, "", atLoginStage("query_membership_and_credits", err)
	}
	if id.User.ID != balance.ID || balance.Remaining == nil {
		return Report{}, "", atLoginStage("query_membership_and_credits", errors.New("identity or credits missing or inconsistent"))
	}
	subject := strconv.FormatInt(id.User.ID, 10)
	report := Report{Region: c.region, Account: account, MembershipType: balance.Plan, AvailableCredits: *balance.Remaining}
	report.AvailableModels, report.ModelCount = id.catalog()
	var err error
	report.DuplicateLogins, err = c.duplicateLogins(account, subject)
	if err != nil {
		return Report{}, "", atLoginStage("account_binding", err)
	}
	return report, subject, nil
}

func (c *Client) duplicateLogins(account, subject string) ([]string, error) {
	var duplicates []string
	keys, err := c.store.Keys()
	if err != nil {
		return nil, err
	}
	for _, key := range keys {
		other, ok := strings.CutPrefix(key, c.prefix)
		if !ok || other == account {
			continue
		}
		bundle, err := c.auth.LoadTokenBundle(other)
		if err != nil {
			return nil, err
		}
		if bundle.Subject.Expose() == subject {
			duplicates = append(duplicates, other)
		}
	}
	return duplicates, nil
}

func (c *Client) access(ctx context.Context, account string) (mcpclient.TokenBundle, error) {
	return c.accessFor(ctx, account, c.scopes)
}

func (c *Client) accessFor(ctx context.Context, account string, required string) (mcpclient.TokenBundle, error) {
	if err := validateAccount(account); err != nil {
		return mcpclient.TokenBundle{}, err
	}
	bundle, err := c.auth.LoadTokenBundle(account)
	if err != nil {
		return mcpclient.TokenBundle{}, err
	}
	if bundle.Resource != c.mcp.Endpoint() || bundle.TokenEndpoint != c.origin+"/auth/token" || bundle.Subject.IsEmpty() {
		return mcpclient.TokenBundle{}, errors.New("kling: account does not match the OAuth region")
	}
	if c.binding != "" && c.binding != c.store.BindingID(c.prefix, bundle.Subject) {
		return mcpclient.TokenBundle{}, ErrJournalAffinity
	}
	if _, err := c.auth.ValidAccessToken(ctx, account); err != nil {
		return mcpclient.TokenBundle{}, err
	}
	current, err := c.auth.LoadTokenBundle(account)
	if err != nil {
		return mcpclient.TokenBundle{}, err
	}
	if current.Subject.Expose() != bundle.Subject.Expose() || current.Resource != bundle.Resource ||
		current.TokenEndpoint != bundle.TokenEndpoint {
		return mcpclient.TokenBundle{}, errors.New("kling: saved identity or region changed")
	}
	if required == GenerationScopes && (c.scopes != GenerationScopes || !c.canGenerate(current)) {
		return mcpclient.TokenBundle{}, errors.New("kling: log in with --allow-generation")
	}
	if current.Scope != "" && !hasScopes(current.Scope, required) {
		return mcpclient.TokenBundle{}, errors.New("kling: missing required OAuth permissions")
	}
	return current, nil
}

// Check 使用已加密保存的授权，只查询原区域的账号和积分。
func (c *Client) Check(ctx context.Context, account string) (Report, error) {
	bundle, err := c.access(ctx, account)
	if err != nil {
		return Report{}, err
	}
	report, subject, err := c.inspect(ctx, account, bundle.AccessToken)
	if err != nil {
		return Report{}, err
	}
	if bundle.Subject.Expose() != subject {
		return Report{}, errors.New("kling: signed-in account changed")
	}
	report.CanGenerate = c.canGenerate(bundle)
	return report, nil
}
