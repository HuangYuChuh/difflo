package kling

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/HuangYuChuh/difflo/internal/mcpclient"
)

// Report 只向命令行返回账号摘要，不暴露上游用户编号和凭据。
type Report struct {
	Resource         string                `json:"resource"`
	CanGenerate      bool                  `json:"can_generate"`
	Region           Region                `json:"region"`
	Account          string                `json:"account"`
	MembershipType   string                `json:"membership_type"`
	AvailableCredits float64               `json:"available_credits"`
	ModelCount       int                   `json:"model_count"`
	AvailableModels  map[string]ToolModels `json:"available_models"`
	GenerationTools  []string              `json:"generation_tools"`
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

func (c *Client) inspect(ctx context.Context, account string, token mcpclient.TokenBundle) (Report, string, error) {
	remote, err := c.remote(token.Resource)
	if err != nil {
		return Report{}, "", err
	}
	read := func(tool string, dst any) error {
		raw, err := remote.CallTool(ctx, account, token.AccessToken, tool, map[string]any{})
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
	report.Resource = remote.Endpoint()
	tools, err := remote.ListTools(ctx, account, token.AccessToken)
	if err != nil {
		return Report{}, "", atLoginStage("tools_list", errors.New("kling: could not read the server tool list"))
	}
	report.GenerationTools = id.Models.generationTools(tools)
	report.DuplicateLogins, err = c.duplicateLogins(account, subject)
	if err != nil {
		return Report{}, "", atLoginStage("account_binding", err)
	}
	return report, subject, nil
}

// 同时核对服务端工具目录和当前账号的模型授权。能看到工具不代表获准使用。
func (catalog ModelCatalog) generationTools(tools []mcpclient.ToolInfo) []string {
	names := make([]string, 0, len(catalog))
	for _, tool := range tools {
		if slices.ContainsFunc(catalog[tool.Name].Models, func(m ModelSpec) bool { return m.Name != "" }) {
			names = append(names, tool.Name)
		}
	}
	slices.Sort(names)
	return slices.Compact(names)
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

// 将授权与资源一起传递，防止旧版凭据被发送到插件地址。
type authorization struct {
	mcpclient.TokenBundle
	remote *mcpclient.Client
}

func (c *Client) access(ctx context.Context, account string) (authorization, error) {
	return c.accessFor(ctx, account, c.scopes)
}

func (c *Client) accessFor(ctx context.Context, account string, required string) (authorization, error) {
	var empty authorization
	if err := validateAccount(account); err != nil {
		return empty, err
	}
	bundle, err := c.auth.LoadTokenBundle(account)
	if err != nil {
		return empty, err
	}
	remote, err := c.remote(bundle.Resource)
	if err != nil || bundle.TokenEndpoint != c.origin+"/auth/token" || bundle.Subject.IsEmpty() {
		return empty, errors.New("kling: account does not match the OAuth region or resource")
	}
	if c.binding != "" && c.binding != c.store.BindingID(c.prefix, bundle.Subject) {
		return empty, ErrJournalAffinity
	}
	if _, err := c.auth.ValidAccessToken(ctx, account); err != nil {
		return empty, err
	}
	current, err := c.auth.LoadTokenBundle(account)
	if err != nil {
		return empty, err
	}
	if current.Subject.Expose() != bundle.Subject.Expose() || current.Resource != bundle.Resource ||
		current.TokenEndpoint != bundle.TokenEndpoint {
		c.invalidateCache(account)
		return empty, errors.New("kling: saved identity or region changed")
	}
	if current.AccessToken.Expose() != bundle.AccessToken.Expose() {
		c.invalidateCache(account)
	}
	if required == GenerationScopes && (c.scopes != GenerationScopes || !c.canGenerate(current)) {
		return empty, errors.New("kling: log in with --allow-generation")
	}
	if current.Scope != "" && !hasScopes(current.Scope, required) {
		return empty, errors.New("kling: missing required OAuth permissions")
	}
	return authorization{TokenBundle: current, remote: remote}, nil
}

// Check 使用已加密保存的授权，只查询原区域的账号和积分。
func (c *Client) Check(ctx context.Context, account string) (Report, error) {
	bundle, err := c.access(ctx, account)
	if err != nil {
		return Report{}, err
	}
	report, subject, err := c.inspect(ctx, account, bundle.TokenBundle)
	if err != nil {
		return Report{}, err
	}
	if bundle.Subject.Expose() != subject {
		return Report{}, errors.New("kling: signed-in account changed")
	}
	report.CanGenerate = c.canGenerate(bundle.TokenBundle)
	return report, nil
}
