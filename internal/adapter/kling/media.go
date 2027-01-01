package kling

import (
	"net/netip"
	"net/url"
	"path"
	"slices"
	"strings"
)

type mediaHosts struct {
	upload    []string
	reference []string
	result    []string
}

// Built-in official root domains per region.
// Host matching accepts the root domain itself or any subdomain (*.root).
var verifiedHosts = map[Region]mediaHosts{
	RegionCN: {
		upload:    []string{"klingai.com"},
		reference: []string{"klingai.com", "kechuangai.com"},
		result:    []string{"klingai.com", "kechuangai.com"},
	},
	RegionGlobal: {
		upload:    []string{"kling.ai", "klingai.com", "kechuangai.com"},
		reference: []string{"kling.ai", "klingai.com", "kechuangai.com"},
		result:    []string{"kling.ai", "klingai.com", "kechuangai.com"},
	},
}

// GenerationReady gates generation login, routing, upload, and submission.
func (r Region) GenerationReady() bool {
	hosts := verifiedHosts[r]
	return len(hosts.result) > 0 && len(hosts.upload) > 0 && len(hosts.reference) > 0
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

func trustedMediaURL(raw string, roots []string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Fragment != "" ||
		u.Host == "" || u.Host != u.Hostname() || u.Path == "" || u.Path == "/" ||
		isLocalAssetPath(u.Path) {
		return false
	}
	host := strings.ToLower(u.Hostname())
	if _, err := netip.ParseAddr(host); err == nil {
		return false
	}
	for _, root := range roots {
		if matchesRootDomain(host, root) {
			return true
		}
	}
	return false
}

// ValidResultURL validates raw against the region's built-in official root domains.
func (r Region) ValidResultURL(raw string) bool {
	return trustedMediaURL(raw, verifiedHosts[r].result)
}

// ValidResultURLWithExtras validates raw against the region's built-in official root domains
// plus any operator-configured extra_media_domains.
func (r Region) ValidResultURLWithExtras(raw string, extra []string) bool {
	return trustedMediaURL(raw, mergeDomains(verifiedHosts[r].result, extra))
}

func (r Region) validUploadURL(raw string, extra []string) bool {
	return trustedMediaURL(raw, mergeDomains(verifiedHosts[r].upload, extra))
}

func (r Region) validReferenceURL(raw string, extra []string) bool {
	return trustedMediaURL(raw, mergeDomains(verifiedHosts[r].reference, extra))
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
