package vault

import (
	"encoding/json"
	"net/http"
	"net/url"
	"reflect"
	"regexp"
	"strings"
	"unicode/utf8"
)

var nonSensitiveTokenMetricKeys = map[string]struct{}{
	"maxtokens":        {},
	"mintokens":        {},
	"prompttokens":     {},
	"completiontokens": {},
	"inputtokens":      {},
	"outputtokens":     {},
	"totaltokens":      {},
	"tokencount":       {},
	"tokensused":       {},
	"tokenusage":       {},
	"tokenlimit":       {},
	"cachedtokens":     {},
	"reasoningtokens":  {},
}

var sensitiveExactNormalizedKeys = map[string]struct{}{
	"ticket":         {},
	"uploadticket":   {},
	"accesskeyid":    {},
	"ossaccesskeyid": {},
	"awsaccesskeyid": {},
	"ks3accesskeyid": {},
	"codeverifier":   {},
	"mcpsessionid":   {},
	"kssig":          {},
	"authkey":        {},
}

var (
	authSchemePattern = regexp.MustCompile(`(?i)\b(Bearer|Basic|Digest|Token)\s+([A-Za-z0-9._~+/=-]{4,})`)

	authHeaderInlinePattern = regexp.MustCompile(`(?i)\b((?:Proxy-)?Authorization\s*:\s*)(?:(Bearer|Basic|Digest|Token)\s+)?("[^"]*"|'[^']*'|[^\s,;&)]+)`)

	cookieHeaderPattern = regexp.MustCompile(`(?i)\b((?:Set-)?Cookie\s*:\s*)([^\r\n"']+)`)

	jsonStringFieldPattern = regexp.MustCompile(`"((?:\\.|[^"\\])+)"(\s*:\s*)"(?:\\.|[^"\\])*"`)

	escapedJSONStringFieldPattern = regexp.MustCompile(`\\"([A-Za-z0-9_.-]+)\\"(\s*:\s*)\\"(?:\\\\\\\\|\\\\\\"|\\\\[^\\"]|\\[^\\"]|[^\\"])*\\"`)

	multipartFieldPattern = regexp.MustCompile(`(?i)(Content-Disposition\s*:\s*form-data\s*;[^\r\n]*?\bname\s*=\s*"([^"]+)"[^\r\n]*(?:\r?\n[A-Za-z0-9-]+:\s*[^\r\n]+)*\r?\n\r?\n)([\s\S]*?)(\r?\n--[^\r\n]+|\z)`)

	escapedMultipartFieldPattern = regexp.MustCompile(`(?i)(Content-Disposition\s*:\s*form-data\s*;[^\\\r\n]*?\bname\s*=\s*\\"([^"\\]+)\\"(?:\\r\\n|\\n)(?:[A-Za-z0-9-]+:\s*[^\\\r\n]+(?:\\r\\n|\\n))*(?:\\r\\n|\\n))([\s\S]*?)((?:\\r\\n|\\n)--[^"\\\r\n]+|\\"|\z)`)

	inlineMultipartNameValuePattern = regexp.MustCompile(`(?i)(\bname\s*=\s*"([A-Za-z0-9_.-]+)"\s*(?:,\s*|\s+)(?:value\s*[:=]\s*|[:=]\s*))("[^"]*"|'[^']*'|[^\s,;&)]+)`)

	urlUserinfoPattern = regexp.MustCompile(`([A-Za-z][A-Za-z0-9+.-]*://)([^/\s"'\\@]+)(@)`)

	escapedURLUserinfoPattern = regexp.MustCompile(`([A-Za-z][A-Za-z0-9+.-]*:\\/\\/)([^/\s"'\\@]+)(@)`)

	urlQueryPairPattern = regexp.MustCompile(`(?i)(^|[?&]|\\u0026)([A-Za-z0-9_.-]+)(=)((?:\\/|[^&\s"'\\])+)`)

	cliFlagPattern = regexp.MustCompile(`(--[A-Za-z0-9][A-Za-z0-9_-]*)(\s*=\s*|\s+)("[^"]*"|'[^']*'|[^\s,;&]+)`)

	kvPairPattern = regexp.MustCompile(`\b([A-Za-z_][A-Za-z0-9_.-]*)(\s*[:=]\s*)("[^"]*"|'[^']*'|[^\s,;&)]+)`)

	knownTokenLiteralPatterns = []*regexp.Regexp{
		regexp.MustCompile(`\beyJ[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}\b`),
		regexp.MustCompile(`\bsk-(?:proj-|live-|test-)?[A-Za-z0-9_-]{8,}\b`),
		regexp.MustCompile(`\bAIza[0-9A-Za-z_-]{16,}\b`),
		regexp.MustCompile(`\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{16,}\b`),
		regexp.MustCompile(`\bgithub_pat_[A-Za-z0-9_]{20,}\b`),
		regexp.MustCompile(`\bya29\.[0-9A-Za-z._-]{10,}\b`),
		regexp.MustCompile(`\b1//[0-9A-Za-z_-]{10,}\b`),
		regexp.MustCompile(`\bxox[baprs]-[A-Za-z0-9-]{12,}\b`),
		regexp.MustCompile(`\bAKIA[0-9A-Z]{16}\b`),
	}
)

// IsSensitiveKey 判断字段名、Header 名、环境变量名或参数名是否属于敏感凭据字段。
func IsSensitiveKey(key string) bool {
	trimmed := strings.TrimSpace(strings.TrimLeft(key, "-"))
	if trimmed == "" {
		return false
	}

	norm := normalizeKey(trimmed)
	if norm == "" {
		return false
	}
	if _, ok := nonSensitiveTokenMetricKeys[norm]; ok {
		return false
	}
	if _, ok := sensitiveExactNormalizedKeys[norm]; ok {
		return true
	}
	lowerTrimmed := strings.ToLower(trimmed)
	if strings.HasPrefix(lowerTrimmed, "x-amz-") || strings.HasPrefix(lowerTrimmed, "x_amz_") || strings.HasPrefix(norm, "xamz") {
		return true
	}

	sensitiveSubstrings := []string{
		"apikey",
		"clientkey",
		"accesstoken",
		"refreshtoken",
		"idtoken",
		"authtoken",
		"oauthtoken",
		"bearertoken",
		"sessiontoken",
		"vidutoken",
		"csrftoken",
		"xsrftoken",
		"apitoken",
		"authorization",
		"cookie",
		"secret",
		"password",
		"passwd",
		"privatekey",
		"credential",
		"sessionid",
		"sessionkey",
		"authkey",
	}
	for _, sub := range sensitiveSubstrings {
		if strings.Contains(norm, sub) {
			return true
		}
	}

	for _, seg := range splitKeySegments(trimmed) {
		switch seg {
		case "token", "tokens", "pwd", "sig", "signature":
			return true
		}
	}
	return false
}

// Redact 对任意文本（错误消息、日志行、URL、Header、CLI 参数、环境变量、JSON 文本）中的敏感凭据执行安全脱敏。
func Redact(text string) string {
	return redactText(text, 0)
}

// RedactURL 对单个 URL（例如代理地址）执行结构化用户凭据脱敏，保留协议、主机与端口。
func RedactURL(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.User == nil {
		return Redact(trimmed)
	}
	hasUser := parsed.User.Username() != ""
	_, hasPass := parsed.User.Password()
	if !hasUser && !hasPass {
		return Redact(trimmed)
	}
	parsed.User = nil
	clean := parsed.String()
	prefix := parsed.Scheme + "://"
	if strings.HasPrefix(clean, prefix) {
		clean = prefix + RedactedPlaceholder + "@" + strings.TrimPrefix(clean, prefix)
	}
	return Redact(clean)
}

func redactText(text string, depth int) string {
	if text == "" {
		return ""
	}
	out := text
	out = urlUserinfoPattern.ReplaceAllString(out, `${1}`+RedactedPlaceholder+`${3}`)
	out = escapedURLUserinfoPattern.ReplaceAllString(out, `${1}`+RedactedPlaceholder+`${3}`)

	out = jsonStringFieldPattern.ReplaceAllStringFunc(out, func(match string) string {
		parts := jsonStringFieldPattern.FindStringSubmatch(match)
		if len(parts) < 3 {
			return match
		}
		prefix := `"` + parts[1] + `"` + parts[2]
		if IsSensitiveKey(parts[1]) {
			return prefix + `"` + RedactedPlaceholder + `"`
		}
		// MCP 的 text 字段可以多次封装 JSON，先逐层解码再识别票据和签名边界。
		quoted := match[len(prefix):]
		if !strings.Contains(quoted, `\`) {
			return match
		}
		var inner string
		if depth >= 8 || json.Unmarshal([]byte(quoted), &inner) != nil {
			return prefix + `"` + RedactedPlaceholder + `"`
		}
		clean := redactText(inner, depth+1)
		if clean == inner {
			return match
		}
		encoded, err := json.Marshal(clean)
		if err != nil {
			return prefix + `"` + RedactedPlaceholder + `"`
		}
		return prefix + string(encoded)
	})

	out = escapedJSONStringFieldPattern.ReplaceAllStringFunc(out, func(match string) string {
		parts := escapedJSONStringFieldPattern.FindStringSubmatch(match)
		if len(parts) < 3 || !IsSensitiveKey(parts[1]) {
			return match
		}
		return `\"` + parts[1] + `\"` + parts[2] + `\"` + RedactedPlaceholder + `\"`
	})

	out = multipartFieldPattern.ReplaceAllStringFunc(out, func(match string) string {
		parts := multipartFieldPattern.FindStringSubmatch(match)
		if len(parts) < 5 || !IsSensitiveKey(parts[2]) {
			return match
		}
		return parts[1] + RedactedPlaceholder + parts[4]
	})

	out = escapedMultipartFieldPattern.ReplaceAllStringFunc(out, func(match string) string {
		parts := escapedMultipartFieldPattern.FindStringSubmatch(match)
		if len(parts) < 5 || !IsSensitiveKey(parts[2]) {
			return match
		}
		return parts[1] + RedactedPlaceholder + parts[4]
	})

	out = inlineMultipartNameValuePattern.ReplaceAllStringFunc(out, func(match string) string {
		parts := inlineMultipartNameValuePattern.FindStringSubmatch(match)
		if len(parts) < 4 || !IsSensitiveKey(parts[2]) {
			return match
		}
		return parts[1] + RedactedPlaceholder
	})

	out = urlQueryPairPattern.ReplaceAllStringFunc(out, func(match string) string {
		parts := urlQueryPairPattern.FindStringSubmatch(match)
		if len(parts) < 5 || (!IsSensitiveKey(parts[2]) && !strings.EqualFold(parts[2], "key")) {
			return match
		}
		return parts[1] + parts[2] + parts[3] + RedactedPlaceholder
	})

	out = cookieHeaderPattern.ReplaceAllString(out, `${1}`+RedactedPlaceholder)

	out = authHeaderInlinePattern.ReplaceAllStringFunc(out, func(match string) string {
		parts := authHeaderInlinePattern.FindStringSubmatch(match)
		if len(parts) < 4 {
			return match
		}
		if parts[2] != "" {
			return parts[1] + parts[2] + " " + RedactedPlaceholder
		}
		return parts[1] + RedactedPlaceholder
	})

	out = authSchemePattern.ReplaceAllString(out, `$1 `+RedactedPlaceholder)

	out = cliFlagPattern.ReplaceAllStringFunc(out, func(match string) string {
		parts := cliFlagPattern.FindStringSubmatch(match)
		if len(parts) < 4 || !IsSensitiveKey(parts[1]) {
			return match
		}
		sep := parts[2]
		return parts[1] + sep + RedactedPlaceholder
	})

	out = kvPairPattern.ReplaceAllStringFunc(out, func(match string) string {
		parts := kvPairPattern.FindStringSubmatch(match)
		if len(parts) < 4 || !IsSensitiveKey(parts[1]) {
			return match
		}
		if strings.Contains(parts[3], RedactedPlaceholder) {
			return match
		}
		return parts[1] + parts[2] + RedactedPlaceholder
	})

	for _, pat := range knownTokenLiteralPatterns {
		out = pat.ReplaceAllString(out, RedactedPlaceholder)
	}
	return out
}

// RedactHeaders 返回脱敏后的 http.Header 深拷贝，不会修改入参。
func RedactHeaders(headers http.Header) http.Header {
	if headers == nil {
		return nil
	}
	return http.Header(redactMultiMap(headers, false))
}

// RedactValues 返回脱敏后的 url.Values 深拷贝，不会修改入参。
func RedactValues(values url.Values) url.Values {
	if values == nil {
		return nil
	}
	return url.Values(redactMultiMap(values, true))
}

func redactMultiMap(in map[string][]string, treatBareKeySensitive bool) map[string][]string {
	out := make(map[string][]string, len(in))
	for k, vals := range in {
		if IsSensitiveKey(k) || (treatBareKeySensitive && strings.EqualFold(strings.TrimSpace(k), "key")) {
			if len(vals) == 0 {
				out[k] = []string{RedactedPlaceholder}
				continue
			}
			redacted := make([]string, len(vals))
			for i := range vals {
				redacted[i] = RedactedPlaceholder
			}
			out[k] = redacted
			continue
		}
		copied := make([]string, len(vals))
		for i, v := range vals {
			copied[i] = Redact(v)
		}
		out[k] = copied
	}
	return out
}

// RedactMap 返回递归脱敏后的 map[string]any 深拷贝，不会修改入参。
func RedactMap(input map[string]any) map[string]any {
	if input == nil {
		return nil
	}
	out := make(map[string]any, len(input))
	for k, v := range input {
		if IsSensitiveKey(k) {
			out[k] = RedactedPlaceholder
			continue
		}
		out[k] = redactAny(v)
	}
	return out
}

// RedactStringMap 返回脱敏后的 map[string]string 深拷贝，不会修改入参。
func RedactStringMap(input map[string]string) map[string]string {
	if input == nil {
		return nil
	}
	out := make(map[string]string, len(input))
	for k, v := range input {
		if IsSensitiveKey(k) {
			out[k] = RedactedPlaceholder
			continue
		}
		out[k] = Redact(v)
	}
	return out
}

func redactAny(v any) any {
	switch val := v.(type) {
	case nil:
		return nil
	case SecretString:
		return RedactedPlaceholder
	case *SecretString:
		return RedactedPlaceholder
	case string:
		return Redact(val)
	case json.RawMessage:
		if utf8.Valid(val) {
			return json.RawMessage(Redact(string(val)))
		}
		return RedactedPlaceholder
	case []byte:
		if utf8.Valid(val) {
			return []byte(Redact(string(val)))
		}
		return []byte(RedactedPlaceholder)
	case error:
		return Redact(val.Error())
	case http.Header:
		return RedactHeaders(val)
	case url.Values:
		return RedactValues(val)
	case map[string][]string:
		return redactMultiMap(val, false)
	case http.Cookie:
		c := val
		c.Value = RedactedPlaceholder
		return c
	case *http.Cookie:
		if val == nil {
			return nil
		}
		c := *val
		c.Value = RedactedPlaceholder
		return &c
	case map[string]any:
		return RedactMap(val)
	case map[string]string:
		return RedactStringMap(val)
	case []any:
		copied := make([]any, len(val))
		for i, item := range val {
			copied[i] = redactAny(item)
		}
		return copied
	case []string:
		copied := make([]string, len(val))
		for i, item := range val {
			copied[i] = Redact(item)
		}
		return copied
	default:
		return redactReflect(v)
	}
}

func redactReflect(v any) any {
	rv := reflect.ValueOf(v)
	if !rv.IsValid() {
		return nil
	}
	switch rv.Kind() {
	case reflect.Pointer:
		if rv.IsNil() {
			return nil
		}
		return redactReflect(rv.Elem().Interface())
	case reflect.Slice, reflect.Array:
		n := rv.Len()
		out := make([]any, n)
		for i := 0; i < n; i++ {
			out[i] = redactAny(rv.Index(i).Interface())
		}
		return out
	case reflect.Map:
		if rv.IsNil() {
			return nil
		}
		if rv.Type().Key().Kind() == reflect.String {
			out := make(map[string]any, rv.Len())
			iter := rv.MapRange()
			for iter.Next() {
				k := iter.Key().String()
				if IsSensitiveKey(k) {
					out[k] = RedactedPlaceholder
				} else {
					out[k] = redactAny(iter.Value().Interface())
				}
			}
			return out
		}
		return v
	case reflect.Struct:
		rt := rv.Type()
		out := make(map[string]any, rt.NumField())
		for i := 0; i < rt.NumField(); i++ {
			sf := rt.Field(i)
			if !sf.IsExported() {
				continue
			}
			name := sf.Name
			if tag := sf.Tag.Get("json"); tag != "" {
				tagName := strings.Split(tag, ",")[0]
				if tagName == "-" {
					continue
				}
				if tagName != "" {
					name = tagName
				}
			}
			if IsSensitiveKey(name) || IsSensitiveKey(sf.Name) {
				out[name] = RedactedPlaceholder
			} else {
				out[name] = redactAny(rv.Field(i).Interface())
			}
		}
		return out
	default:
		return v
	}
}

func normalizeKey(key string) string {
	var b strings.Builder
	b.Grow(len(key))
	for _, r := range strings.ToLower(key) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func splitKeySegments(key string) []string {
	var segments []string
	var cur strings.Builder
	flush := func() {
		if cur.Len() > 0 {
			segments = append(segments, strings.ToLower(cur.String()))
			cur.Reset()
		}
	}
	runes := []rune(key)
	for i, r := range runes {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9'):
			if i > 0 && cur.Len() > 1 {
				prev := runes[i-1]
				if prev >= 'A' && prev <= 'Z' && (r >= 'a' && r <= 'z') {
					text := cur.String()
					lastUpper := text[len(text)-1:]
					prefix := text[:len(text)-1]
					segments = append(segments, strings.ToLower(prefix))
					cur.Reset()
					cur.WriteString(lastUpper)
				}
			}
			cur.WriteRune(r)
		case r >= 'A' && r <= 'Z':
			if i > 0 && cur.Len() > 0 {
				prev := runes[i-1]
				if (prev >= 'a' && prev <= 'z') || (prev >= '0' && prev <= '9') {
					flush()
				}
			}
			cur.WriteRune(r)
		default:
			flush()
		}
	}
	flush()
	return segments
}
