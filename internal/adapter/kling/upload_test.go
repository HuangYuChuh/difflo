package kling

import (
	"bytes"
	"crypto/rand"
	"image"
	"image/png"
	"io"
	"mime"
	"mime/multipart"
	"testing"

	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func stagedPNG(t *testing.T) staging.AssetData {
	t.Helper()
	var encoded bytes.Buffer
	if err := png.Encode(&encoded, image.NewRGBA(image.Rect(0, 0, 8, 8))); err != nil {
		t.Fatal(err)
	}
	store := staging.NewMemoryAssetStore()
	meta, err := store.Save(t.Context(), "参考图.png", staging.MimePNG, encoded.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	asset, err := store.Load(t.Context(), meta.AssetID)
	if err != nil {
		t.Fatal(err)
	}
	return asset
}

func TestUploadFormRoundTrip(t *testing.T) {
	t.Parallel()
	asset := stagedPNG(t)
	ticket := vault.NewSecretString(rand.Text())
	form, err := BuildUploadForm(asset, ticket)
	if err != nil {
		t.Fatal(err)
	}
	typ, params, err := mime.ParseMediaType(form.ContentType)
	if err != nil || typ != "multipart/form-data" {
		t.Fatal("无效表单类型", err)
	}
	data, err := io.ReadAll(form.Body)
	if err != nil || int64(len(data)) != form.ContentLength {
		t.Fatal("表单长度与实际传输长度不一致", err)
	}
	reader := multipart.NewReader(bytes.NewReader(data), params["boundary"])
	for _, name := range []string{"ticket", "file"} {
		part, err := reader.NextPart()
		if err != nil || part.FormName() != name {
			t.Fatal("表单字段顺序错误", err)
		}
		value, err := io.ReadAll(part)
		if err != nil {
			t.Fatal(err)
		}
		if name == "ticket" && string(value) != ticket.Expose() {
			t.Fatal("上传凭据与原值不一致")
		}
		if name == "file" && (part.FileName() != asset.Meta.Filename || part.Header.Get("Content-Type") != asset.Meta.MimeType ||
			!bytes.Equal(value, asset.Data)) {
			t.Fatal("文件内容或元数据发生改变")
		}
	}
	if _, err := reader.NextPart(); err != io.EOF {
		t.Fatal("存在额外表单字段", err)
	}
	asset.Meta.Filename += "\r\n"
	if _, err := BuildUploadForm(asset, ticket); err == nil {
		t.Fatal("文件名不应包含控制符")
	}
}
