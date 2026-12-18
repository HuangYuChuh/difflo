package libtv

import "github.com/HuangYuChuh/difflo/internal/mcpclient"

// oauthKeyLayout 返回保持存量 AES-256-GCM AAD 字节级兼容的 LibTV Vault 键布局。
func oauthKeyLayout() mcpclient.KeyLayout {
	return mcpclient.PrefixKeyLayout(vaultKeyPrefix, pendingKeyPrefix)
}

func tokenVaultKey(accountID string) (string, error) {
	return oauthKeyLayout().TokenKey(accountID)
}
