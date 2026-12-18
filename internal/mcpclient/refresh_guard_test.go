package mcpclient

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/HuangYuChuh/difflo/internal/vault"
)

func TestStaleRefreshCannotReplaceLogin(t *testing.T) {
	v := newTestVault(t)
	c := NewOAuthClient(OAuthConfig{Vault: v})
	account := t.Name()
	next := func() TokenBundle {
		return TokenBundle{AccessToken: vault.NewSecretString(rand.Text())}
	}
	old := next()
	if err := c.SaveTokenBundle(account, old); err != nil {
		t.Fatal(err)
	}
	if err := v.Delete("mcp/oauth/" + account); err != nil {
		t.Fatal(err)
	}
	if err := c.saveRefresh(account, old, next()); !errors.Is(err, ErrTokenMissing) {
		t.Fatal("已删除的授权被恢复", err)
	}
	login := next()
	if err := c.SaveTokenBundle(account, login); err != nil {
		t.Fatal(err)
	}
	if err := c.saveRefresh(account, old, next()); err == nil {
		t.Fatal("旧授权刷新应报错")
	}
	if got, err := c.LoadTokenBundle(account); err != nil || got != login {
		t.Fatal("新登录被覆盖", err)
	}
}

func TestToolErrorPreservesPrivateEvidence(t *testing.T) {
	id := rand.Text()
	body, err := json.Marshal(map[string]any{
		"isError": true, "content": []map[string]string{{"type": "text", "text": "TASK.PointNotEnough"}},
		"structuredContent": map[string]string{"generationId": id},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = unwrapToolResult(body)
	var rpc *RPCError
	if !errors.As(err, &rpc) || !strings.Contains(string(rpc.StructuredContent), id) || strings.Contains(err.Error(), id) {
		t.Fatal("结构化回执应保留在提交结果中且不得写入错误消息")
	}
}
