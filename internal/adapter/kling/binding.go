package kling

import (
	"errors"
	"strings"

	"github.com/HuangYuChuh/difflo/internal/mcpclient"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

// DeleteCredential 在删除旧版授权前保留身份摘要，保证旧任务仍然归属原用户。
func DeleteCredential(store vault.Vault, key string) error {
	rest, ok := strings.CutPrefix(key, TokenPrefix)
	if !ok {
		return store.Delete(key)
	}
	site, account, ok := strings.Cut(rest, "/")
	if !ok || Region(site).ValidateAccount(account) != nil {
		return errors.New("kling: invalid credential name")
	}
	c, err := New(Region(site), store, nil)
	if err != nil {
		return err
	}
	return store.Update(func(tx vault.Vault) error {
		b, err := c.auth.LoadTokenFrom(tx, account)
		if errors.Is(err, mcpclient.ErrTokenMissing) {
			return nil
		}
		if err != nil {
			return err
		}
		return c.removeLogin(tx, key, account, b)
	})
}

func (c *Client) removeLogin(tx vault.Vault, key, account string, b mcpclient.TokenBundle) error {
	if !b.Subject.IsEmpty() {
		if err := c.bindLogin(tx, account, b); err != nil {
			return err
		}
	}
	return tx.Delete(key)
}

// 同一名称再次登录时仍使用原绑定。未登录账号保留区域，不继承其他区域的余额。
func (c *Client) accountBinding(account string) (string, error) {
	bound, err := c.store.Get(BindingPrefix + string(c.region) + "/" + account)
	if err != nil && !errors.Is(err, vault.ErrSecretNotFound) {
		return "", err
	}
	b, err := c.auth.LoadTokenBundle(account)
	if errors.Is(err, mcpclient.ErrTokenMissing) {
		return bound.Expose(), nil
	}
	if err != nil {
		return "", err
	}
	id := c.store.BindingID(c.prefix, b.Subject)
	if b.Subject.IsEmpty() || (!bound.IsEmpty() && bound.Expose() != id) {
		return "", ErrJournalAffinity
	}
	return id, nil
}
