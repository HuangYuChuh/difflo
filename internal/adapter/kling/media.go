package kling

import (
	"net/netip"
	"net/url"
	"path"
	"slices"
	"strings"
	"unicode"
)

var (
	knownCNDirectDomains = []string{"klingai.com", "kechuangai.com"}
	knownGlobalDomains   = []string{"kling.ai"}
)

// GenerationReady gates generation login, routing, upload, and submission.
func (r Region) GenerationReady() bool {
	return r == RegionCN || r == RegionGlobal
}

// NormalizeMediaDomains trims, lowercases, and deduplicates configured domain suffixes.
func NormalizeMediaDomains(domains []string) []string {
	if len(domains) == 0 {
		return nil
	}
	out := make([]string, 0, len(domains))
	for _, raw := range domains {
		d := strings.ToLower(strings.TrimSpace(raw))
		if d == "" || slices.Contains(out, d) {
			continue
		}
		out = append(out, d)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func matchesRootDomain(host, root string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	r := strings.ToLower(strings.TrimSpace(root))
	if h == "" || r == "" {
		return false
	}
	return h == r || strings.HasSuffix(h, "."+r)
}

func mergeDomains(base, extra []string) []string {
	if len(extra) == 0 {
		return base
	}
	merged := make([]string, 0, len(base)+len(extra))
	merged = append(merged, base...)
	for _, raw := range extra {
		d := strings.ToLower(strings.TrimSpace(raw))
		if d == "" || slices.Contains(merged, d) {
			continue
		}
		merged = append(merged, d)
	}
	return merged
}

// MatchesCNDirectMediaHost reports whether host matches Kling's built-in CN direct domains
// (klingai.com, kechuangai.com) or any operator-configured extra_media_domains.
func MatchesCNDirectMediaHost(host string, extra []string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	if !ValidPublicMediaHost(h) {
		return false
	}
	for _, root := range mergeDomains(knownCNDirectDomains, extra) {
		if matchesRootDomain(h, root) {
			return true
		}
	}
	return false
}

// MatchesKnownKlingMediaHost reports whether host matches Kling's built-in CN or Global domains
// or any operator-configured extra_media_domains.
func MatchesKnownKlingMediaHost(host string, extra []string) bool {
	if MatchesCNDirectMediaHost(host, extra) {
		return true
	}
	h := strings.ToLower(strings.TrimSpace(host))
	if !ValidPublicMediaHost(h) {
		return false
	}
	for _, root := range knownGlobalDomains {
		if matchesRootDomain(h, root) {
			return true
		}
	}
	return false
}

// ValidPublicMediaHost checks that rawHost is a structurally valid public DNS hostname
// (no IP literals, single-label hosts, localhost, *.localhost, *.local, *.internal, or empty/invalid labels).
func ValidPublicMediaHost(rawHost string) bool {
	if rawHost == "" || strings.TrimSpace(rawHost) != rawHost {
		return false
	}
	host := strings.ToLower(rawHost)
	if len(host) > 253 {
		return false
	}
	if _, err := netip.ParseAddr(host); err == nil {
		return false
	}
	if strings.HasPrefix(host, ".") || strings.HasSuffix(host, ".") || !strings.Contains(host, ".") {
		return false
	}
	if host == "localhost" ||
		strings.HasSuffix(host, ".localhost") ||
		strings.HasSuffix(host, ".local") ||
		strings.HasSuffix(host, ".internal") {
		return false
	}
	labels := strings.Split(host, ".")
	for _, label := range labels {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for i := 0; i < len(label); i++ {
			ch := label[i]
			isLetter := ch >= 'a' && ch <= 'z'
			isDigit := ch >= '0' && ch <= '9'
			if !isLetter && !isDigit && ch != '-' {
				return false
			}
		}
	}
	tld := labels[len(labels)-1]
	return tld[0] >= 'a' && tld[0] <= 'z'
}

// ValidMediaURL validates an upload, reference, or result URL returned in an official Kling MCP response
// using strict HTTPS structural checks and anti-SSRF hostname rules.
func ValidMediaURL(raw string) bool {
	if raw == "" || strings.TrimSpace(raw) != raw || strings.Contains(raw, "#") {
		return false
	}
	for _, r := range raw {
		if unicode.IsSpace(r) || r < 0x20 || r == 0x7f {
			return false
		}
	}
	u, err := url.Parse(raw)
	if err != nil || u.Opaque != "" || u.Scheme != "https" || u.User != nil || u.Fragment != "" ||
		u.Host == "" || u.Host != u.Hostname() || u.Path == "" || u.Path == "/" ||
		isLocalAssetPath(u.Path) {
		return false
	}
	return ValidPublicMediaHost(u.Hostname())
}

func trustedMediaURL(raw string, roots []string) bool {
	if !ValidMediaURL(raw) {
		return false
	}
	u, err := url.Parse(raw)
	if err != nil {
		return false
	}
	host := strings.ToLower(u.Hostname())
	for _, root := range roots {
		if matchesRootDomain(host, root) {
			return true
		}
	}
	return false
}

// ValidResultURL validates raw under Kling's official MCP response HTTPS + SSRF-safe media policy.
func (r Region) ValidResultURL(raw string) bool {
	return r.GenerationReady() && ValidMediaURL(raw)
}

// ValidResultURLWithExtras validates raw under Kling's official MCP response HTTPS + SSRF-safe media policy.
func (r Region) ValidResultURLWithExtras(raw string, _ []string) bool {
	return r.GenerationReady() && ValidMediaURL(raw)
}

func (r Region) validUploadURL(raw string, _ []string) bool {
	return r.GenerationReady() && ValidMediaURL(raw)
}

func (r Region) validReferenceURL(raw string, _ []string) bool {
	return r.GenerationReady() && ValidMediaURL(raw)
}

func (w work) resultURL(r Region, preferWatermarkFree bool, extra ...[]string) (string, bool) {
	var extras []string
	if len(extra) > 0 {
		extras = extra[0]
	}
	switch w.ContentType {
	case "audio":
		for _, raw := range []string{w.AudioMP3, w.AudioWAV} {
			if r.ValidResultURLWithExtras(raw, extras) {
				return raw, true
			}
		}
		return "", false
	case "image", "video":
	default:
		return "", false
	}
	if preferWatermarkFree && r.ValidResultURLWithExtras(w.WatermarkFree, extras) {
		return w.WatermarkFree, true
	}
	return w.URL, r.ValidResultURLWithExtras(w.URL, extras)
}

func isLocalAssetPath(rawPath string) bool {
	clean := path.Clean("/" + rawPath)
	return clean == "/v1/media/assets" || strings.HasPrefix(clean, "/v1/media/assets/")
}
