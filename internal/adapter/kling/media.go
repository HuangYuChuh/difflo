package kling

import (
	"net/url"
	"slices"
	"strings"
)

type mediaHosts struct {
	upload    []string
	reference []string
	result    []string
}

// 每个区域分别核实上传、素材和成品域名。未验证的区域不能发送任务。
var verifiedHosts = map[Region]mediaHosts{
	RegionCN: {
		upload:    []string{"klingai.com"},
		reference: []string{"p2-fdl.klingai.com", "p4-fdl.klingai.com"},
		result:    []string{"p2-fdl.klingai.com", "p4-fdl.klingai.com", "v2-fdl.kechuangai.com", "v4-fdl.kechuangai.com"},
	},
}

// GenerationReady 统一约束生成登录、路由、上传和提交。尚未核验的区域只允许查询。
func (r Region) GenerationReady() bool {
	hosts := verifiedHosts[r]
	return len(hosts.result) > 0 && len(hosts.upload) > 0 && len(hosts.reference) > 0
}

func trustedMediaURL(raw string, hosts []string) bool {
	u, err := url.Parse(raw)
	return err == nil && u.Scheme == "https" && u.User == nil && u.Fragment == "" &&
		u.Host != "" && u.Host == u.Hostname() && u.Path != "" && u.Path != "/" &&
		!strings.HasPrefix(u.Path, "/v1/media/assets/") && slices.Contains(hosts, strings.ToLower(u.Host))
}

func (r Region) ValidResultURL(raw string) bool {
	return trustedMediaURL(raw, verifiedHosts[r].result)
}

func (w work) resultURL(r Region, preferWatermarkFree bool) (string, bool) {
	switch w.ContentType {
	case "audio":
		for _, raw := range []string{w.AudioMP3, w.AudioWAV} {
			if r.ValidResultURL(raw) {
				return raw, true
			}
		}
		return "", false
	case "image", "video":
	default:
		return "", false
	}
	if preferWatermarkFree && r.ValidResultURL(w.WatermarkFree) {
		return w.WatermarkFree, true
	}
	return w.URL, r.ValidResultURL(w.URL)
}
