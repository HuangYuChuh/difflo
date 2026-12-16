package vault

import "log/slog"

// RedactedPlaceholder 是所有受保护凭据在日志、JSON、文本与格式化输出中的统一脱敏占位符。
const RedactedPlaceholder = "[REDACTED]"

// SecretString 封装敏感凭据明文，阻断默认字符串格式化、JSON 序列化与结构化日志的意外泄漏。
type SecretString struct {
	value string
}

// NewSecretString 将原始敏感字符串包装为受脱敏保护的 SecretString。
func NewSecretString(raw string) SecretString {
	return SecretString{value: raw}
}

// Expose 显式提取底层凭据明文，仅供下游鉴权边界按需调用。
func (s SecretString) Expose() string {
	return s.value
}

// Value 与 Expose 等价，返回底层凭据明文。
func (s SecretString) Value() string {
	return s.value
}

// IsEmpty 返回底层明文是否为空字符串。
func (s SecretString) IsEmpty() bool {
	return s.value == ""
}

// String 实现 fmt.Stringer，始终返回脱敏占位符。
func (s SecretString) String() string {
	return RedactedPlaceholder
}

// GoString 实现 fmt.GoStringer，防止 %#v 输出底层字段。
func (s SecretString) GoString() string {
	return RedactedPlaceholder
}

// MarshalJSON 实现 json.Marshaler，始终序列化为 "[REDACTED]"。
func (s SecretString) MarshalJSON() ([]byte, error) {
	return []byte(`"` + RedactedPlaceholder + `"`), nil
}

// MarshalText 实现 encoding.TextMarshaler，始终输出脱敏字节。
func (s SecretString) MarshalText() ([]byte, error) {
	return []byte(RedactedPlaceholder), nil
}

// LogValue 实现 slog.LogValuer，确保结构化日志永不记录原始明文。
func (s SecretString) LogValue() slog.Value {
	return slog.StringValue(RedactedPlaceholder)
}
