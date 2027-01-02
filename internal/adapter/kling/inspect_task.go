package kling

import (
	"context"
	"errors"
	"net/url"
	"regexp"
	"slices"
	"strings"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

// TaskReport 不包含任务编号、下载地址或作品引用。
type TaskReport struct {
	Region   Region       `json:"region"`
	Resource string       `json:"resource"`
	Status   string       `json:"status"`
	Works    []WorkReport `json:"works"`
}

type WorkReport struct {
	Kind        string   `json:"kind"`
	Hosts       []string `json:"hosts"`
	Trusted     bool     `json:"trusted"`
	CanFinalize bool     `json:"can_finalize"`
}

var generationIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,256}$`)

func ValidGenerationID(id string) bool {
	return generationIDPattern.MatchString(id)
}

// CheckTask 只查询一个已知任务，不下载媒体，不自动添加可信域名。
func (c *Client) CheckTask(ctx context.Context, account, id string) (TaskReport, error) {
	var empty TaskReport
	if !ValidGenerationID(id) {
		return empty, errors.New("kling: expected an existing generation ID")
	}
	b, err := c.accessFor(ctx, account, "generation.read")
	if err != nil {
		return empty, err
	}
	r, err := b.queryTask(ctx, account, map[string]any{"generationId": id})
	if err != nil {
		return empty, errors.New("kling: unable to verify existing task on this account")
	}
	return c.taskReport(b.Resource, r)
}

func (c *Client) taskReport(resource string, r queryResponse) (TaskReport, error) {
	var empty TaskReport
	phase, err := taskPhase(r.Status)
	if err != nil {
		return empty, err
	}
	result := TaskReport{Region: c.region, Resource: resource, Status: strings.ToLower(r.Status), Works: []WorkReport{}}
	if phase != domain.PhaseSucceeded {
		return result, nil
	}
	_, draftErr := r.currentDraft()
	for _, w := range r.Works {
		switch w.ContentType {
		case "image", "video", "audio":
		default:
			return empty, errors.New("kling: unrecognized task media type")
		}
		_, trusted := w.resultURL(c.region, true, c.extraMediaDomains)
		item := WorkReport{Kind: w.ContentType, Hosts: []string{}, Trusted: trusted, CanFinalize: draftErr == nil}
		for _, raw := range []string{w.URL, w.WatermarkFree, w.AudioMP3, w.AudioWAV} {
			if raw == "" {
				continue
			}
			u, err := url.Parse(raw)
			if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
				u.Host != u.Hostname() || u.Fragment != "" {
				return empty, errors.New("kling: invalid work URL")
			}
			item.Hosts = append(item.Hosts, strings.ToLower(u.Hostname()))
		}
		slices.Sort(item.Hosts)
		item.Hosts = slices.Compact(item.Hosts)
		result.Works = append(result.Works, item)
	}
	return result, nil
}
