package libtv

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func (a *Adapter) verifyDoctor(ctx context.Context, accountID string, token vault.SecretString, acc AccountConfig) error {
	raw, err := a.mcp.CallTool(ctx, accountID, token, "doctor", map[string]any{})
	if err != nil {
		return fmt.Errorf("%w: doctor call failed: %s", ErrAccountNotReady, vault.Redact(err.Error()))
	}
	var doc struct {
		Status             string `json:"status"`
		ExecutionAdmission struct {
			CanvasRun bool `json:"canvasRun"`
		} `json:"executionAdmission"`
		Membership *struct {
			Active bool `json:"active"`
		} `json:"membership,omitempty"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return fmt.Errorf("%w: decode doctor response: %s", ErrAccountNotReady, vault.Redact(err.Error()))
	}
	if !strings.EqualFold(strings.TrimSpace(doc.Status), "ready") {
		return fmt.Errorf("%w: status=%q", ErrAccountNotReady, doc.Status)
	}
	if !doc.ExecutionAdmission.CanvasRun {
		return fmt.Errorf("%w: canvasRun admission is false", ErrAccountNotReady)
	}
	if acc.ExpectedMember && (doc.Membership == nil || !doc.Membership.Active) {
		return fmt.Errorf("%w: membership is inactive", ErrAccountNotReady)
	}
	return nil
}

func (a *Adapter) resolveWeeklyProject(
	ctx context.Context,
	accountID string,
	token vault.SecretString,
	acc AccountConfig,
) (string, error) {
	prefix := strings.TrimSpace(acc.ProjectPrefix)
	if prefix == "" {
		prefix = "difflo"
	}
	year, week := a.clock().ISOWeek()
	workspaceName := fmt.Sprintf("%s-%04d-W%02d", prefix, year, week)
	cacheKey := accountID + ":" + workspaceName

	a.mu.RLock()
	cached := a.projectCache[cacheKey]
	a.mu.RUnlock()
	if cached != "" {
		return cached, nil
	}

	raw, err := a.mcp.CallTool(ctx, accountID, token, "list_projects", map[string]any{"limit": 50})
	if err != nil {
		return "", fmt.Errorf("libtv list_projects: %s", vault.Redact(err.Error()))
	}

	type projectItem struct {
		UUID string          `json:"uuid"`
		ID   json.RawMessage `json:"id"`
		Name string          `json:"name"`
	}
	var listResp struct {
		Projects        []projectItem `json:"projects"`
		ProjectMetaList []projectItem `json:"projectMetaList"`
		Data            *struct {
			ProjectMetaList []projectItem `json:"projectMetaList"`
			Projects        []projectItem `json:"projects"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &listResp); err == nil {
		allProjects := make([]projectItem, 0, len(listResp.Projects)+len(listResp.ProjectMetaList))
		allProjects = append(allProjects, listResp.Projects...)
		allProjects = append(allProjects, listResp.ProjectMetaList...)
		if listResp.Data != nil {
			allProjects = append(allProjects, listResp.Data.ProjectMetaList...)
			allProjects = append(allProjects, listResp.Data.Projects...)
		}
		for _, p := range allProjects {
			if strings.EqualFold(strings.TrimSpace(p.Name), workspaceName) {
				if id := firstNonEmpty(p.UUID, decodeJSONString(p.ID)); id != "" {
					a.cacheProject(cacheKey, id)
					return id, nil
				}
			}
		}
	}

	projectIdemKey := buildProjectIdempotencyKey(workspaceName)
	createdRaw, err := a.mcp.CallTool(ctx, accountID, token, "create_project", map[string]any{
		"name":           workspaceName,
		"idempotencyKey": projectIdemKey,
	})
	if err != nil {
		return "", fmt.Errorf("libtv create_project: %s", vault.Redact(err.Error()))
	}
	var createResp struct {
		ProjectID   string          `json:"projectId"`
		UUID        string          `json:"uuid"`
		ProjectUUID string          `json:"projectUuid"`
		ID          json.RawMessage `json:"id"`
		Project     *struct {
			UUID string          `json:"uuid"`
			ID   json.RawMessage `json:"id"`
		} `json:"project"`
	}
	if err := json.Unmarshal(createdRaw, &createResp); err != nil {
		return "", fmt.Errorf("libtv create_project decode: %s", vault.Redact(err.Error()))
	}
	var nestedUUID, nestedID string
	if createResp.Project != nil {
		nestedUUID = createResp.Project.UUID
		nestedID = decodeJSONString(createResp.Project.ID)
	}
	projectID := firstNonEmpty(createResp.ProjectID, nestedUUID, createResp.UUID, createResp.ProjectUUID, decodeJSONString(createResp.ID), nestedID)
	if projectID == "" {
		return "", errors.New("libtv create_project returned empty project uuid")
	}
	a.cacheProject(cacheKey, projectID)
	return projectID, nil
}

func buildProjectIdempotencyKey(workspaceName string) string {
	var b strings.Builder
	b.WriteString("difflo:project:")
	for _, r := range workspaceName {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == ':' || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	key := b.String()
	if len(key) > 255 {
		key = key[:255]
	}
	return key
}

func (a *Adapter) cacheProject(cacheKey, projectID string) {
	a.mu.Lock()
	a.projectCache[cacheKey] = projectID
	a.mu.Unlock()
}

func (a *Adapter) uploadReferenceAsset(
	ctx context.Context,
	accountID string,
	token vault.SecretString,
	projectUUID string,
	refID string,
) (string, error) {
	asset, err := a.loadReferenceAsset(ctx, refID)
	if err != nil {
		return "", err
	}

	ticketRaw, err := a.mcp.CallTool(ctx, accountID, token, "upload_ticket", map[string]any{
		"projectUuid": projectUUID,
		"filename":    asset.Filename,
		"contentType": asset.ContentType,
		"size":        len(asset.Data),
	})
	if err != nil {
		return "", fmt.Errorf("libtv upload_ticket: %s", vault.Redact(err.Error()))
	}

	var ticket struct {
		UploadURL string            `json:"uploadUrl"`
		URL       string            `json:"url"`
		TicketID  string            `json:"ticketId"`
		ObjectKey string            `json:"objectKey"`
		FileField string            `json:"fileField"`
		Mode      string            `json:"completeMode"`
		Fields    map[string]string `json:"fields"`
	}
	if err := json.Unmarshal(ticketRaw, &ticket); err != nil {
		return "", fmt.Errorf("libtv upload_ticket decode: %s", vault.Redact(err.Error()))
	}
	uploadURL := firstNonEmpty(ticket.UploadURL, ticket.URL)
	if uploadURL == "" {
		return "", errors.New("libtv upload_ticket returned empty uploadUrl")
	}

	if err := a.postMultipartOSS(ctx, uploadURL, ticket.Fields, ticket.FileField, asset); err != nil {
		return "", err
	}

	completeTool := "upload_complete"
	if strings.EqualFold(strings.TrimSpace(ticket.Mode), "upload_media") {
		completeTool = "upload_media"
	}
	compRaw, err := a.mcp.CallTool(ctx, accountID, token, completeTool, map[string]any{
		"projectUuid": projectUUID,
		"ticketId":    ticket.TicketID,
		"objectKey":   ticket.ObjectKey,
		"filename":    asset.Filename,
	})
	if err != nil {
		return "", fmt.Errorf("libtv %s: %s", completeTool, vault.Redact(err.Error()))
	}

	var compResp struct {
		NodeID      string `json:"nodeId"`
		NodeIDSnake string `json:"node_id"`
	}
	if err := json.Unmarshal(compRaw, &compResp); err != nil {
		return "", fmt.Errorf("libtv %s decode: %s", completeTool, vault.Redact(err.Error()))
	}
	nodeID := firstNonEmpty(compResp.NodeID, compResp.NodeIDSnake)
	if nodeID == "" {
		return "", fmt.Errorf("libtv %s returned empty node_id", completeTool)
	}
	return nodeID, nil
}

func (a *Adapter) loadReferenceAsset(ctx context.Context, refID string) (ReferenceAsset, error) {
	if a.refLoader != nil {
		return a.refLoader(ctx, refID)
	}
	data, err := os.ReadFile(refID)
	if err != nil {
		return ReferenceAsset{}, fmt.Errorf("%w: load reference %q: %s", ErrInvalidParameter, refID, vault.Redact(err.Error()))
	}
	contentType := http.DetectContentType(data)
	return ReferenceAsset{
		Filename:    filepath.Base(refID),
		ContentType: contentType,
		Data:        data,
	}, nil
}

func (a *Adapter) postMultipartOSS(
	ctx context.Context,
	uploadURL string,
	fields map[string]string,
	fileField string,
	asset ReferenceAsset,
) error {
	parsedUpload, err := url.Parse(strings.TrimSpace(uploadURL))
	if err != nil || (parsedUpload.Scheme != "https" && parsedUpload.Scheme != "http") || parsedUpload.Host == "" || parsedUpload.User != nil {
		return fmt.Errorf("%w: invalid oss upload url", ErrInvalidParameter)
	}
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)

	keys := make([]string, 0, len(fields))
	for k := range fields {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		if err := writer.WriteField(k, fields[k]); err != nil {
			return fmt.Errorf("libtv oss multipart field %s: %s", k, vault.Redact(err.Error()))
		}
	}

	fieldName := strings.TrimSpace(fileField)
	if fieldName == "" {
		fieldName = "file"
	}
	part, err := writer.CreateFormFile(fieldName, asset.Filename)
	if err != nil {
		return fmt.Errorf("libtv oss multipart file: %s", vault.Redact(err.Error()))
	}
	if _, err := part.Write(asset.Data); err != nil {
		return fmt.Errorf("libtv oss multipart write: %s", vault.Redact(err.Error()))
	}
	if err := writer.Close(); err != nil {
		return fmt.Errorf("libtv oss multipart close: %s", vault.Redact(err.Error()))
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, uploadURL, &body)
	if err != nil {
		return fmt.Errorf("libtv oss request: %s", vault.Redact(err.Error()))
	}
	req.Header.Set("Content-Type", writer.FormDataContentType())

	resp, err := a.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("libtv oss upload failed: %s", vault.Redact(err.Error()))
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		respBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("libtv oss upload status %d: %s", resp.StatusCode, vault.Redact(string(respBytes)))
	}
	return nil
}

func (a *Adapter) pollTask(
	ctx context.Context,
	accountID string,
	token vault.SecretString,
	projectUUID string,
	taskID string,
	nodeID string,
) (adapter.UpstreamStatus, error) {
	raw, err := a.mcp.CallTool(ctx, accountID, token, "task_status", map[string]any{
		"project_id": projectUUID,
		"task_id":    taskID,
	})
	if err != nil {
		return adapter.UpstreamStatus{}, err
	}

	var st struct {
		Status      string `json:"status"`
		Readiness   string `json:"readiness"`
		Outcome     string `json:"outcome"`
		Progress    int    `json:"progress"`
		NodeID      string `json:"nodeId"`
		NodeIDSnake string `json:"node_id"`
		NodeKey     string `json:"nodeKey"`
		NodeKeySnk  string `json:"node_key"`
		Artifacts   []struct {
			NodeKey    string `json:"nodeKey"`
			NodeKeySnk string `json:"node_key"`
			NodeID     string `json:"nodeId"`
			NodeIDSnk  string `json:"node_id"`
		} `json:"artifacts"`
		Error   any    `json:"error"`
		Reason  string `json:"reason"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(raw, &st); err != nil {
		return adapter.UpstreamStatus{}, fmt.Errorf("libtv poll decode task_status: %s", vault.Redact(err.Error()))
	}

	var phase domain.JobPhase
	if strings.EqualFold(strings.TrimSpace(st.Readiness), "TERMINAL_READY") {
		phase = mapTaskPhase(firstNonEmpty(st.Outcome, st.Status, "FAILED"))
	} else if strings.TrimSpace(st.Readiness) != "" {
		phase = domain.PhaseRunning
	} else {
		phase = mapTaskPhase(firstNonEmpty(st.Status, st.Outcome))
	}

	var artifactNode string
	for _, art := range st.Artifacts {
		if k := firstNonEmpty(art.NodeKey, art.NodeKeySnk, art.NodeID, art.NodeIDSnk); k != "" {
			artifactNode = k
			break
		}
	}
	errStr := formatAnyError(st.Error)

	switch phase {
	case domain.PhaseSucceeded:
		targetNode := firstNonEmpty(artifactNode, st.NodeKey, st.NodeKeySnk, st.NodeID, st.NodeIDSnake, nodeID)
		urls, err := a.readAndValidateNodeURLs(ctx, accountID, token, projectUUID, taskID, targetNode)
		if err != nil {
			return adapter.UpstreamStatus{}, err
		}
		return adapter.UpstreamStatus{
			Phase:     domain.PhaseSucceeded,
			Progress:  100,
			MediaURLs: urls,
		}, nil

	case domain.PhaseFailed:
		errText := vault.Redact(firstNonEmpty(errStr, st.Reason, st.Message))
		errCode, _ := ClassifyError(errText)
		if errText == "" {
			errText = "libtv upstream task failed"
		}
		return adapter.UpstreamStatus{
			Phase:     domain.PhaseFailed,
			Progress:  st.Progress,
			ErrorCode: errCode,
			ErrorText: errText,
		}, nil

	case domain.PhaseCanceled:
		return adapter.UpstreamStatus{
			Phase:     domain.PhaseCanceled,
			Progress:  st.Progress,
			ErrorCode: "libtv_task_canceled",
			ErrorText: vault.Redact(firstNonEmpty(st.Reason, st.Message, "task canceled")),
		}, nil

	case domain.PhaseQueued:
		progress := st.Progress
		if progress <= 0 {
			progress = 10
		}
		return adapter.UpstreamStatus{Phase: domain.PhaseQueued, Progress: progress}, nil

	default:
		progress := st.Progress
		if progress <= 0 {
			progress = 50
		}
		return adapter.UpstreamStatus{Phase: domain.PhaseRunning, Progress: progress}, nil
	}
}

func (a *Adapter) readAndValidateNodeURLs(
	ctx context.Context,
	accountID string,
	token vault.SecretString,
	projectUUID string,
	taskID string,
	nodeID string,
) ([]string, error) {
	args := map[string]any{
		"projectId": projectUUID,
	}
	if nodeID != "" {
		args["node"] = nodeID
	} else {
		args["node"] = taskID
	}
	raw, err := a.mcp.CallTool(ctx, accountID, token, "read_node", args)
	if err != nil {
		return nil, fmt.Errorf("libtv read_node: %s", vault.Redact(err.Error()))
	}

	var nodeResp struct {
		MediaURLs []string `json:"mediaUrls"`
		URLs      []string `json:"urls"`
		Data      *struct {
			URL json.RawMessage `json:"url"`
		} `json:"data"`
		Node *struct {
			Data *struct {
				URL json.RawMessage `json:"url"`
			} `json:"data"`
		} `json:"node"`
		Images []struct {
			URL string `json:"url"`
		} `json:"images"`
		Outputs []struct {
			URL string `json:"url"`
		} `json:"outputs"`
	}
	if err := json.Unmarshal(raw, &nodeResp); err != nil {
		return nil, fmt.Errorf("libtv read_node decode: %s", vault.Redact(err.Error()))
	}

	var rawURLs []string
	if nodeResp.Node != nil && nodeResp.Node.Data != nil {
		rawURLs = append(rawURLs, decodeURLField(nodeResp.Node.Data.URL)...)
	}
	if nodeResp.Data != nil {
		rawURLs = append(rawURLs, decodeURLField(nodeResp.Data.URL)...)
	}
	rawURLs = append(rawURLs, nodeResp.MediaURLs...)
	rawURLs = append(rawURLs, nodeResp.URLs...)
	for _, img := range nodeResp.Images {
		rawURLs = append(rawURLs, img.URL)
	}
	for _, out := range nodeResp.Outputs {
		rawURLs = append(rawURLs, out.URL)
	}

	valid := make([]string, 0, len(rawURLs))
	for _, candidate := range rawURLs {
		if strings.TrimSpace(candidate) == "" {
			continue
		}
		safeURL, err := ValidateResultURL(candidate)
		if err != nil {
			return nil, err
		}
		if !slices.Contains(valid, safeURL) {
			valid = append(valid, safeURL)
		}
	}
	if len(valid) == 0 {
		return nil, errors.New("libtv read_node returned no valid media urls")
	}
	return valid, nil
}

func decodeJSONString(raw json.RawMessage) string {
	if len(bytes.TrimSpace(raw)) == 0 {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return strings.TrimSpace(s)
	}
	return ""
}

func decodeURLField(raw json.RawMessage) []string {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	var single string
	if err := json.Unmarshal(raw, &single); err == nil {
		if strings.TrimSpace(single) != "" {
			return []string{single}
		}
		return nil
	}
	var list []string
	if err := json.Unmarshal(raw, &list); err == nil {
		return list
	}
	return nil
}

func formatAnyError(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return strings.TrimSpace(x)
	default:
		b, err := json.Marshal(x)
		if err != nil {
			return fmt.Sprint(x)
		}
		return strings.TrimSpace(string(b))
	}
}
