package gemini

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
)

const maxModelProbePages = 8

// ProbeModels 调用零扣费 GET {base_url}/v1beta/models 校验端点连通性、API Key 有效性与可用模型列表。
func (a *Adapter) ProbeModels(ctx context.Context, accountID string) (ProbeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ProbeResult{}, err
	}
	if err := a.baseCtx.Err(); err != nil {
		return ProbeResult{}, err
	}

	acc, err := a.accountConfig(accountID)
	if err != nil {
		return ProbeResult{}, err
	}
	apiKey, err := a.readAPIKey(acc)
	if err != nil {
		return ProbeResult{}, err
	}

	baseModelsURL, err := resolveModelsURL(acc.BaseURL, "")
	if err != nil {
		return ProbeResult{}, err
	}

	probeTimeout := acc.Timeout
	if probeTimeout <= 0 || probeTimeout > DefaultProbeTimeout {
		probeTimeout = DefaultProbeTimeout
	}
	reqCtx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()

	stopBaseWatch := context.AfterFunc(a.baseCtx, cancel)
	defer stopBaseWatch()

	seen := make(map[string]struct{})
	models := make([]string, 0)
	pageToken := ""

	for page := 0; page < maxModelProbePages; page++ {
		targetURL, uErr := resolveModelsURL(acc.BaseURL, pageToken)
		if uErr != nil {
			return ProbeResult{}, uErr
		}
		var resp listModelsResponse
		if err := a.doJSON(reqCtx, acc, http.MethodGet, targetURL, apiKey, nil, &resp); err != nil {
			return ProbeResult{}, err
		}
		if resp.Error != nil && (strings.TrimSpace(resp.Error.Message) != "" || strings.TrimSpace(resp.Error.Status) != "") {
			statusCode := extractNumericStatusCode(resp.Error.Code)
			if statusCode < http.StatusBadRequest {
				statusCode = http.StatusBadGateway
			}
			rawBody, _ := json.Marshal(googleErrorEnvelope{Error: resp.Error})
			return ProbeResult{}, classifyHTTPError(statusCode, nil, rawBody, a.clock(), apiKey)
		}

		for _, entry := range resp.Models {
			id := strings.TrimSpace(entry.Name)
			id = strings.TrimPrefix(id, "models/")
			if id == "" {
				continue
			}
			cleanID := redactWithSecrets(id, apiKey)
			if _, exists := seen[cleanID]; !exists {
				seen[cleanID] = struct{}{}
				models = append(models, cleanID)
			}
		}

		next := strings.TrimSpace(resp.NextPageToken)
		if next == "" || next == pageToken {
			break
		}
		pageToken = next
	}

	return ProbeResult{
		AccountID: accountID,
		Endpoint:  redactWithSecrets(baseModelsURL, apiKey),
		Models:    models,
	}, nil
}

func resolveModelsURL(baseURL string, pageToken string) (string, error) {
	parsed, versionedPath, err := parseNormalizedV1BetaBase(baseURL)
	if err != nil {
		return "", err
	}
	parsed.Path = versionedPath + "/models"
	parsed.RawPath = ""
	if tok := strings.TrimSpace(pageToken); tok != "" {
		q := url.Values{}
		q.Set("pageToken", tok)
		parsed.RawQuery = q.Encode()
	}
	return parsed.String(), nil
}
