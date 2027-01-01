package kling

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"path/filepath"
	"strings"
	"time"
	"unicode"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

// UploadForm 只包含表单正文及其长度，不能继承 MCP 的认证头。
type UploadForm struct {
	ContentType   string
	ContentLength int64
	Body          io.Reader
}

type uploadTicket struct {
	Ticket   string `json:"ticket"`
	URL      string `json:"uploadUrl"`
	ExpireAt int64  `json:"expireAt"`
}

func (ticket uploadTicket) validUntil() time.Time {
	if ticket.ExpireAt > 1e12 {
		return time.UnixMilli(ticket.ExpireAt)
	}
	return time.Unix(ticket.ExpireAt, 0)
}

func validateReference(asset staging.AssetData) error {
	switch asset.Meta.MimeType {
	case staging.MimeMP4:
		return nil
	case staging.MimePNG, staging.MimeJPEG:
		size, _, err := image.DecodeConfig(bytes.NewReader(asset.Data))
		if err != nil || min(size.Width, size.Height) <= 0 ||
			max(size.Width, size.Height) > 2*min(size.Width, size.Height) || max(size.Width, size.Height) >= 4096 {
			return errors.New("kling: expected a PNG or JPEG below 4K with aspect ratio between 1:2 and 2:1")
		}
		return nil
	default:
		return staging.ErrUnsupportedFormat
	}
}

func validateExtendedReference(asset staging.AssetData) error {
	switch asset.Meta.MimeType {
	case staging.MimeMP3, staging.MimeWAV:
		if len(asset.Data) == 0 {
			return staging.ErrEmptyAsset
		}
		if limit, ok := staging.MaxBytesForMime(asset.Meta.MimeType); !ok || int64(len(asset.Data)) > limit {
			return staging.ErrAssetTooLarge
		}
		detected, err := staging.DetectMimeType(asset.Data)
		if err != nil {
			return err
		}
		if detected != asset.Meta.MimeType {
			return staging.ErrUnsupportedFormat
		}
		return nil
	default:
		return validateReference(asset)
	}
}

func (c accountClient) upload(ctx context.Context, account string, b authorization, trace uuid.UUID, asset staging.AssetData) (string, error) {
	if err := validateReference(asset); err != nil {
		return "", err
	}
	return c.uploadValidated(ctx, account, b, trace, asset)
}

func (c accountClient) uploadExtended(ctx context.Context, account string, b authorization, trace uuid.UUID, asset staging.AssetData) (string, error) {
	if err := validateExtendedReference(asset); err != nil {
		return "", err
	}
	return c.uploadValidated(ctx, account, b, trace, asset)
}

func (c accountClient) uploadValidated(ctx context.Context, account string, b authorization, trace uuid.UUID, asset staging.AssetData) (string, error) {
	raw, err := b.remote.CallTool(ctx, account, b.AccessToken, "file_upload", map[string]any{
		"filename": asset.Meta.Filename, "contentType": asset.Meta.MimeType,
		"size": asset.Meta.SizeBytes, "taskTraceId": trace.String(),
	})
	if err != nil {
		return "", fmt.Errorf("kling: file_upload: %w", err)
	}
	var ticket uploadTicket
	if err := json.Unmarshal(raw, &ticket); err != nil {
		return "", errors.New("kling: invalid upload ticket")
	}
	return c.sendAsset(ctx, ticket, asset)
}

func (c accountClient) sendAsset(ctx context.Context, ticket uploadTicket, asset staging.AssetData) (string, error) {
	if time.Until(ticket.validUntil()) <= 15*time.Second {
		return "", errors.New("kling: upload ticket expired or expiring")
	}
	if !c.region.validUploadURL(ticket.URL, c.extraMediaDomains) {
		return "", errors.New("kling: untrusted upload host")
	}
	form, err := BuildUploadForm(asset, vault.NewSecretString(ticket.Ticket))
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, ticket.URL, form.Body)
	if err != nil {
		return "", errors.New("kling: invalid upload target")
	}
	req.Header.Set("Content-Type", form.ContentType)
	req.ContentLength = form.ContentLength
	resp, err := c.uploadHTTP.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", errors.New("kling: media upload failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("kling: media upload returned HTTP %d", resp.StatusCode)
	}
	const maxResult = 1 << 20
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResult+1))
	if err != nil || len(body) > maxResult {
		return "", errors.New("kling: invalid upload response")
	}
	return c.region.referenceURL(body, asset.Meta, c.extraMediaDomains)
}

func (r Region) referenceURL(body []byte, meta staging.AssetMeta, extra ...[]string) (string, error) {
	var extras []string
	if len(extra) > 0 {
		extras = extra[0]
	}
	var ref struct {
		Status int `json:"status"`
		Result int `json:"result"`
		Data   struct {
			URL  string `json:"url"`
			Size int64  `json:"fileSize"`
			Kind string `json:"fileType"`
		} `json:"data"`
	}
	kind, _, _ := strings.Cut(meta.MimeType, "/")
	if err := json.Unmarshal(body, &ref); err != nil || ref.Status != http.StatusOK || ref.Result != 1 ||
		ref.Data.Kind != kind || ref.Data.Size != meta.SizeBytes || !r.validReferenceURL(ref.Data.URL, extras) {
		return "", errors.New("kling: missing or untrusted reference URL")
	}
	return ref.Data.URL, nil
}

// BuildUploadForm 通过标准库生成两段边界，直接读取原始素材，避免复制整个视频。
func BuildUploadForm(asset staging.AssetData, ticket vault.SecretString) (UploadForm, error) {
	if ticket.IsEmpty() {
		return UploadForm{}, errors.New("kling: missing upload ticket")
	}
	typ, err := staging.DetectMimeType(asset.Data)
	if err != nil {
		return UploadForm{}, err
	}
	size := int64(len(asset.Data))
	if limit, ok := staging.MaxBytesForMime(typ); !ok || size > limit {
		return UploadForm{}, staging.ErrAssetTooLarge
	}
	name := asset.Meta.Filename
	if asset.Meta.MimeType != typ || asset.Meta.SizeBytes != size || name == "" || name != filepath.Base(name) ||
		strings.ContainsAny(name, "/\\") || strings.IndexFunc(name, unicode.IsControl) >= 0 {
		return UploadForm{}, errors.New("kling: invalid staged asset")
	}
	var framing bytes.Buffer
	w := multipart.NewWriter(&framing)
	if err := w.WriteField("ticket", ticket.Expose()); err != nil {
		return UploadForm{}, err
	}
	h := make(textproto.MIMEHeader)
	h.Set("Content-Type", typ)
	h.Set("Content-Disposition", mime.FormatMediaType("form-data", map[string]string{"name": "file", "filename": name}))
	if _, err := w.CreatePart(h); err != nil {
		return UploadForm{}, err
	}
	split := framing.Len()
	if err := w.Close(); err != nil {
		return UploadForm{}, err
	}
	frame := framing.Bytes()
	return UploadForm{
		ContentType:   w.FormDataContentType(),
		ContentLength: int64(len(frame)) + size,
		Body: io.MultiReader(
			bytes.NewReader(frame[:split]),
			bytes.NewReader(asset.Data),
			bytes.NewReader(frame[split:]),
		),
	}, nil
}
