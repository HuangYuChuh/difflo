package kling

import (
	"bytes"
	"errors"
	"io"
	"mime"
	"mime/multipart"
	"net/textproto"
	"path/filepath"
	"strings"
	"unicode"

	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

// UploadForm 只包含表单正文及其长度，不能继承 MCP 的认证头。
type UploadForm struct {
	ContentType   string
	ContentLength int64
	Body          io.Reader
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
