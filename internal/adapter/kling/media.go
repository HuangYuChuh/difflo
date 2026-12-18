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
var verifiedHosts = map[Region]mediaHosts{}

func trustedMediaURL(raw string, hosts []string) bool {
	u, err := url.Parse(raw)
	return err == nil && u.Scheme == "https" && u.User == nil && u.Fragment == "" &&
		u.Host != "" && u.Host == u.Hostname() && u.Path != "" && u.Path != "/" &&
		!strings.HasPrefix(u.Path, "/v1/media/assets/") && slices.Contains(hosts, strings.ToLower(u.Host))
}

func (r Region) ValidResultURL(raw string) bool {
	return trustedMediaURL(raw, verifiedHosts[r].result)
}
