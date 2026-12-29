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
	case "audio", "audio_mp3", "audio_wav":
		for _, raw := range []string{w.AudioMP3, w.AudioWAV, w.URL} {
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
