package kling

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/mcpclient"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func fixture(t *testing.T, region Region, name string, dst any) {
	t.Helper()
	path := filepath.Join("..", "..", "..", "docs", "fixtures", "kling", string(region), name+".json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, dst); err != nil {
		t.Fatal(err)
	}
}

func newTestStore(t *testing.T) vault.Vault {
	t.Helper()
	key := make([]byte, vault.AES256KeySize)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	defer clear(key)
	store, err := vault.NewMemoryVault(key)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func TestOfficialDiscovery(t *testing.T) {
	t.Parallel()
	for _, region := range []Region{RegionCN, RegionGlobal} {
		c, err := New(region, newTestStore(t), nil)
		if err != nil {
			t.Fatal(err)
		}
		var doc struct {
			Endpoints []struct {
				Status    int                                 `json:"status"`
				Challenge string                              `json:"www_authenticate"`
				Resource  mcpclient.ProtectedResourceMetadata `json:"resource"`
			} `json:"endpoints"`
			Meta mcpclient.AuthServerMetadata `json:"authorization_server"`
		}
		fixture(t, region, "oauth_discovery", &doc)
		if len(doc.Endpoints) != 2 {
			t.Fatal("公开端点数量错误")
		}
		for _, ep := range doc.Endpoints {
			src := ep.Resource.Resource
			got, err := mcpclient.ParseWWWAuthenticateResourceMetadata([]string{ep.Challenge}, src)
			if err != nil || ep.Status != 401 || got == "" || len(ep.Resource.AuthorizationServers) != 1 ||
				ep.Resource.AuthorizationServers[0] != doc.Meta.Issuer {
				t.Fatalf("%s 授权元数据错误 %v", region, err)
			}
		}
		doc.Meta.Resource = doc.Endpoints[1].Resource.Resource
		if err := c.checkMetadata(doc.Meta); err != nil {
			t.Fatal(err)
		}
		for i, expected := range []*mcpclient.Client{c.legacy, c.mcp} {
			got, err := c.remote(doc.Endpoints[i].Resource.Resource)
			if err != nil || got != expected {
				t.Fatal("授权资源没有绑定到原端点", err)
			}
		}
		legacy := doc.Meta
		legacy.Resource = doc.Endpoints[0].Resource.Resource
		if err := c.checkMetadata(legacy); err == nil {
			t.Fatal("插件登录不能接受其他资源的发现结果")
		}
		doc.Meta.TokenEndpoint = doc.Meta.RegistrationEndpoint
		if err := c.checkMetadata(doc.Meta); err == nil {
			t.Fatal("授权地址必须与原区域和用途一致")
		}
	}
}

func TestKlingReadOnlyTools(t *testing.T) {
	t.Parallel()
	client, err := New(RegionCN, newTestStore(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	var tools []mcpclient.ToolInfo
	fixture(t, RegionCN, "tools_list", &tools)
	if len(tools) != 20 {
		t.Fatalf("工具数量 %d", len(tools))
	}
	for _, tool := range tools {
		read := tool.Name == "who_am_i" ||
			tool.Name == "query_membership_and_credits" ||
			tool.Name == "query_tasks" ||
			tool.Name == ToolElementList ||
			tool.Name == ToolElementGet ||
			tool.Name == ToolMotionLibraryList ||
			tool.Name == ToolVoiceList
		if client.mcp.IsAllowedTool(tool.Name) != read {
			t.Fatalf("工具权限错误 %s", tool.Name)
		}
		if !read {
			_, err := client.mcp.CallTool(t.Context(), t.Name(), vault.SecretString{}, tool.Name, nil)
			if !errors.Is(err, mcpclient.ErrToolNotAllowed) {
				t.Fatal("未获授权的工具必须在发送请求前拒绝")
			}
		}
	}
	if ReadScopes != "generation.read account.credit.read" {
		t.Fatal("只读授权范围被更改")
	}
	var id identity
	fixture(t, RegionCN, "models", &id)
	catalog, count := id.catalog()
	if len(catalog) != 7 || count != 14 {
		t.Fatalf("模型清单解析错误 %d %d", len(catalog), count)
	}
	for name, entry := range catalog {
		if !slices.Contains(entry.Models, entry.DefaultModel) {
			t.Fatalf("%s 默认模型缺失", name)
		}
	}
}

func TestRegionIsolationAndCallbackValidation(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	cn, err := New(RegionCN, store, nil)
	if err != nil {
		t.Fatal(err)
	}
	global, err := New(RegionGlobal, store, nil)
	if err != nil {
		t.Fatal(err)
	}
	pkce, err := mcpclient.GeneratePKCEPair()
	if err != nil {
		t.Fatal(err)
	}
	p := mcpclient.PendingSession{
		AccountID: t.Name(), Endpoint: cn.mcp.Endpoint(), Resource: cn.mcp.Endpoint(),
		TokenEndpoint: cn.origin + "/auth/token", RedirectURI: "http://127.0.0.1:3427/oauth/callback",
		ClientID: rand.Text(), State: rand.Text(), Verifier: pkce.Verifier, CreatedAt: time.Now().UTC(),
	}
	if err := cn.auth.SavePendingSession(p.AccountID, p); err != nil {
		t.Fatal(err)
	}
	if _, err := global.auth.LoadPendingSession(p.AccountID); !errors.Is(err, mcpclient.ErrTokenMissing) {
		t.Fatalf("海外站读取到中国站授权 %v", err)
	}
	for _, cb := range []string{
		p.RedirectURI + "?state=" + rand.Text(),
		p.RedirectURI + "?state=" + p.State + "&state=" + p.State,
		p.RedirectURI + "/other?state=" + p.State,
	} {
		if _, err := cn.CompleteLogin(t.Context(), p.AccountID, cb); err == nil {
			t.Fatal("不应接受错误的回调")
		}
		if _, err := cn.auth.LoadPendingSession(p.AccountID); err != nil {
			t.Fatal("无效回调不应消耗有效授权", err)
		}
	}
	if _, err := cn.CompleteLogin(t.Context(), p.AccountID, p.RedirectURI+"?state="+p.State+"&error=access_denied"); err == nil {
		t.Fatal("授权拒绝必须返回错误")
	}
	if len(store.List()) != 0 {
		t.Fatal("授权已拒绝，凭据库应为空")
	}
	p.CreatedAt = time.Now().Add(time.Minute)
	if err := cn.auth.SavePendingSession(p.AccountID, p); err != nil {
		t.Fatal(err)
	}
	_, resumeErr := cn.ResumeLogin(p.AccountID)
	_, completeErr := cn.CompleteLogin(t.Context(), p.AccountID, p.RedirectURI+"?state="+p.State)
	for _, got := range []error{resumeErr, completeErr} {
		var stage *LoginError
		if !errors.As(got, &stage) || stage.Stage != "clock_skew" {
			t.Fatal("本机时间早于注册时间时应提示核对时间")
		}
	}
	if _, err := cn.auth.LoadPendingSession(p.AccountID); err != nil {
		t.Fatal("本机时间异常不应删除待授权请求", err)
	}
	p.CreatedAt = time.Now().Add(-LoginTimeout)
	if err := cn.auth.SavePendingSession(p.AccountID, p); err != nil {
		t.Fatal(err)
	}
	_, err = cn.CompleteLogin(t.Context(), p.AccountID, p.RedirectURI+"?state="+p.State)
	if err == nil || !strings.Contains(err.Error(), "expired") || len(store.List()) != 0 {
		t.Fatal("过期授权必须拒绝并清除")
	}
}

func TestLoopbackTarget(t *testing.T) {
	t.Parallel()
	for _, host := range []string{"localhost:3427", "127.0.0.1", "127.0.0.1:0", "127.0.0.1:65536", "user@127.0.0.1:3427"} {
		if validRedirect("http://" + host + "/oauth/callback") {
			t.Fatal("接受了无效的回调地址")
		}
	}
}

func TestAccountSamplesContainOnlyFieldTypes(t *testing.T) {
	t.Parallel()
	var check func(any)
	check = func(v any) {
		switch val := v.(type) {
		case map[string]any:
			for key, item := range val {
				if vault.IsSensitiveKey(key) {
					t.Fatal("样本不应含有凭据字段")
				}
				check(item)
			}
		case []any:
			for _, item := range val {
				check(item)
			}
		case string:
			if val != "float64" && val != "string" && val != "bool" {
				t.Fatal("样本中发现非类型字符串")
			}
		default:
			t.Fatal("样本中发现未脱敏的字段")
		}
	}
	for _, name := range []string{"who_am_i", "query_membership_and_credits"} {
		var fields map[string]any
		fixture(t, RegionCN, name, &fields)
		check(fields)
	}
}

func TestLoginKeepsOriginalIdentity(t *testing.T) {
	t.Parallel()
	c, err := New(RegionCN, newTestStore(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	user := vault.NewSecretString(rand.Text())
	login := mcpclient.TokenBundle{Subject: user}
	for _, account := range []string{"one", "one", "two"} {
		if err := c.saveLogin(account, login); err != nil {
			t.Fatal(err)
		}
	}
	login.Subject = vault.NewSecretString(rand.Text())
	if err := c.saveLogin("two", login); err == nil {
		t.Fatal("不应允许另一用户覆盖已有绑定")
	}
	dupes, err := c.duplicateLogins("one", user.Expose())
	if err != nil || !slices.Equal(dupes, []string{"two"}) {
		t.Fatal("原账号的重复登录识别错误", err)
	}
}

func TestGenerationRequiresExplicitChinaScope(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	g, err := NewGenerationClient(RegionGlobal, store, nil)
	if err != nil {
		t.Fatal("海外区域已支持生成", err)
	}
	if hasScopes(ReadScopes, g.scopes) || !hasScopes(GenerationScopes, g.scopes) {
		t.Fatal("海外生成权限范围不符")
	}
	c, err := NewGenerationClient(RegionCN, store, nil)
	if err != nil {
		t.Fatal(err)
	}
	if hasScopes(ReadScopes, c.scopes) || !hasScopes("generation.create account.credit.read generation.read", c.scopes) {
		t.Fatal("生成权限与只读授权混淆")
	}
	for _, name := range []string{
		"file_upload", "query_tasks", "image_to_image", "image_to_video", finalTool, "text_to_audio",
		ToolElementList, ToolElementGet, ToolElementCreate, ToolElementUpdate, ToolElementDelete,
		ToolMotionLibraryList, ToolVoiceList, ToolVoiceCreate, ToolAudioEdit,
	} {
		if !c.mcp.IsAllowedTool(name) {
			t.Fatal("缺少工具", name)
		}
	}
	for _, name := range []string{"logout", "feedback", "skill_catalog"} {
		if c.mcp.IsAllowedTool(name) {
			t.Fatal("不应允许调用", name)
		}
	}
}

func TestReadOnlyGrantCannotSubmit(t *testing.T) {
	t.Parallel()
	client, err := NewGenerationClient(RegionCN, newTestStore(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, consent := range []string{"", ReadScopes} {
		if client.canGenerate(mcpclient.TokenBundle{RequestedScope: consent, Scope: GenerationScopes}) {
			t.Fatal("授权服务器返回更多权限时也不得超出本地授权范围")
		}
	}
	if client.canGenerate(mcpclient.TokenBundle{RequestedScope: GenerationScopes, Scope: ReadScopes}) {
		t.Fatal("可灵未授予实际生成权限")
	}
	pair, err := mcpclient.GeneratePKCEPair()
	if err != nil {
		t.Fatal(err)
	}
	pending := mcpclient.PendingSession{
		Scope: ReadScopes, AccountID: t.Name(), ClientID: rand.Text(), Verifier: pair.Verifier,
		Endpoint: client.mcp.Endpoint(), Resource: client.mcp.Endpoint(), TokenEndpoint: client.origin + "/auth/token",
		RedirectURI: "http://127.0.0.1:3427/oauth/callback", State: rand.Text(), CreatedAt: time.Now(),
	}
	if err := client.auth.SavePendingSession(t.Name(), pending); err != nil {
		t.Fatal(err)
	}
	_, err = client.CompleteLogin(t.Context(), t.Name(), pending.RedirectURI+"?state="+pending.State+"&error=access_denied")
	if err == nil || !strings.Contains(err.Error(), "scope mismatch") {
		t.Fatal("只读回调不得升级为生成授权")
	}
	if _, err := client.auth.LoadPendingSession(t.Name()); err != nil {
		t.Fatal(err)
	}
}
