package app

import (
	"bytes"
	"encoding/base64"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/staging"
)

// 两个文件由 FFmpeg 编码同一段 100 毫秒的白噪声。
func TestAudioAssetsRoundTrip(t *testing.T) {
	store, err := staging.NewFileAssetStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(gateway.NewServer("", "", gateway.WithAssetStore(store)).Handler())
	defer server.Close()
	save := NewStagingPersister(store, nil, nil)
	image := "data:audio/mpeg;base64," + base64.StdEncoding.EncodeToString(makeTestPNG(t))
	if _, err := save(t.Context(), domain.MediaAudio, []string{image}); err == nil {
		t.Fatal("不能以声明的音频类型取代文件签名校验")
	}
	for ext, mime := range map[string]string{"mp3": staging.MimeMP3, "wav": staging.MimeWAV} {
		t.Run(ext, func(t *testing.T) {
			data, err := os.ReadFile(filepath.Join("..", "staging", "testdata", "noise."+ext))
			if err != nil {
				t.Fatal(err)
			}
			uri := "data:" + mime + ";base64," + base64.StdEncoding.EncodeToString(data)
			if _, err := save(t.Context(), domain.MediaVideo, []string{uri}); err == nil {
				t.Fatal("视频任务不能返回音频")
			}
			urls, err := save(t.Context(), domain.MediaAudio, []string{uri})
			if err != nil || len(urls) != 1 {
				t.Fatal("音频落盘失败", err)
			}
			if _, err := save(t.Context(), domain.MediaImage, urls); err == nil {
				t.Fatal("已有音频不能作为图片返回")
			}
			resp, err := server.Client().Get(server.URL + urls[0])
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			payload, err := io.ReadAll(resp.Body)
			if err != nil || resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != mime || !bytes.Equal(data, payload) {
				t.Fatal("读取音频的格式或内容不符", err)
			}
		})
	}
}
