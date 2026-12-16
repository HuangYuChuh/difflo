package staging

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func sampleJPEG(extra byte) []byte {
	return []byte{0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, 'J', 'F', 'I', 'F', 0x00, 0x01, extra, 0xFF, 0xD9}
}

func samplePNG(extra byte) []byte {
	return []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n', 0x00, 0x00, 0x00, 0x0D, 'I', 'H', 'D', 'R', extra}
}

func sampleWebP(chunk string, extra byte) []byte {
	buf := []byte("RIFF\x18\x00\x00\x00WEBP")
	if chunk != "" {
		buf = append(buf, []byte(chunk)...)
	}
	buf = append(buf, extra, 0x01, 0x02, 0x03)
	return buf
}

func sampleMP4(majorBrand string, compatBrands []string, extra byte) []byte {
	boxLen := 16 + 4*len(compatBrands)
	buf := make([]byte, boxLen)
	binary.BigEndian.PutUint32(buf[0:4], uint32(boxLen))
	copy(buf[4:8], "ftyp")
	copy(buf[8:12], majorBrand)
	binary.BigEndian.PutUint32(buf[12:16], 0x00000200)
	for i, cb := range compatBrands {
		copy(buf[16+4*i:20+4*i], cb)
	}
	return append(buf, 0x00, 0x00, 0x00, 0x08, 'm', 'd', 'a', 't', extra)
}

func allStoreFactories(t *testing.T) []struct {
	name string
	make func(t *testing.T) AssetStore
} {
	t.Helper()
	return []struct {
		name string
		make func(t *testing.T) AssetStore
	}{
		{
			name: "memory",
			make: func(_ *testing.T) AssetStore {
				return NewMemoryAssetStore()
			},
		},
		{
			name: "file",
			make: func(t *testing.T) AssetStore {
				t.Helper()
				store, err := NewFileAssetStore(filepath.Join(t.TempDir(), "assets"))
				if err != nil {
					t.Fatalf("NewFileAssetStore: %v", err)
				}
				return store
			},
		},
	}
}

func TestMagicByteDetectionAndForgedExtensionRejection(t *testing.T) {
	ctx := context.Background()

	validCases := []struct {
		name         string
		filename     string
		declaredType string
		payload      []byte
		wantMime     string
	}{
		{"jpeg_standard", "photo.jpg", "image/jpeg", sampleJPEG(1), MimeJPEG},
		{"jpeg_mislabeled_octet_stream", "upload.bin", "application/octet-stream", sampleJPEG(2), MimeJPEG},
		{"png_standard", "frame.png", "image/png", samplePNG(1), MimePNG},
		{"webp_vp8", "poster.webp", "image/webp", sampleWebP("VP8 ", 1), MimeWebP},
		{"webp_minimal_riff", "minimal.webp", "", sampleWebP("", 2), MimeWebP},
		{"webp_printable_size_bytes", "ascii_size.webp", "", []byte("RIFF1234WEBPprintable"), MimeWebP},
		{"mp4_isom", "clip.mp4", "video/mp4", sampleMP4("isom", []string{"isom", "iso2", "avc1", "mp41"}, 1), MimeMP4},
		{"mp4_mp42", "clip2.mp4", "video/mp4", sampleMP4("mp42", nil, 2), MimeMP4},
		{"mp4_compat_brand_fallback", "clip3.mp4", "video/mp4", sampleMP4("unkn", []string{"isom", "mp41"}, 3), MimeMP4},
	}

	for _, factory := range allStoreFactories(t) {
		t.Run(factory.name+"_valid_formats", func(t *testing.T) {
			store := factory.make(t)
			for _, tc := range validCases {
				t.Run(tc.name, func(t *testing.T) {
					meta, err := store.Save(ctx, tc.filename, tc.declaredType, tc.payload)
					if err != nil {
						t.Fatalf("Save(%s) unexpected error: %v", tc.name, err)
					}
					if meta.MimeType != tc.wantMime {
						t.Fatalf("expected mime %q, got %q", tc.wantMime, meta.MimeType)
					}
					if meta.SizeBytes != int64(len(tc.payload)) {
						t.Fatalf("expected size %d, got %d", len(tc.payload), meta.SizeBytes)
					}
					wantSum := sha256.Sum256(tc.payload)
					wantHex := hex.EncodeToString(wantSum[:])
					if meta.SHA256 != wantHex {
						t.Fatalf("expected sha256 %q, got %q", wantHex, meta.SHA256)
					}
					if meta.AssetID != "ast_"+wantHex[:24] {
						t.Fatalf("expected deterministic asset_id %q, got %q", "ast_"+wantHex[:24], meta.AssetID)
					}

					statMeta, err := store.Stat(ctx, meta.AssetID)
					if err != nil {
						t.Fatalf("Stat(%s): %v", meta.AssetID, err)
					}
					if statMeta.AssetID != meta.AssetID || statMeta.MimeType != tc.wantMime {
						t.Fatalf("unexpected Stat result: %+v", statMeta)
					}

					loaded, err := store.Load(ctx, meta.AssetID)
					if err != nil {
						t.Fatalf("Load(%s): %v", meta.AssetID, err)
					}
					if !bytes.Equal(loaded.Data, tc.payload) {
						t.Fatalf("loaded payload mismatch")
					}
				})
			}
		})
	}

	forgedCases := []struct {
		name         string
		filename     string
		declaredType string
		payload      []byte
		wantErr      error
	}{
		{"empty_file", "empty.png", "image/png", nil, ErrEmptyAsset},
		{"html_disguised_as_jpg", "avatar.jpg", "image/jpeg", []byte("<html><script>alert(1)</script></html>"), ErrUnsupportedFormat},
		{"text_disguised_as_png", "forged.png", "image/png", []byte("this is plain text pretending to be a PNG"), ErrUnsupportedFormat},
		{"gif_disguised_as_png", "anim.png", "image/png", []byte("GIF89a\x01\x00\x01\x00\x80\x00\x00\xff\xff\xff\x00\x00\x00!"), ErrUnsupportedFormat},
		{"pdf_disguised_as_jpg", "doc.jpg", "image/jpeg", []byte("%PDF-1.7\n1 0 obj\n<<>>\nendobj\n"), ErrUnsupportedFormat},
		{"exe_disguised_as_webp", "trojan.webp", "image/webp", []byte{'M', 'Z', 0x90, 0x00, 0x03, 0x00, 0x00, 0x00}, ErrUnsupportedFormat},
		{"wav_riff_disguised_as_webp", "audio.webp", "image/webp", []byte("RIFF\x24\x00\x00\x00WAVEfmt \x10\x00\x00\x00"), ErrUnsupportedFormat},
		{"avi_riff_disguised_as_webp", "movie.webp", "image/webp", []byte("RIFF\x24\x00\x00\x00AVI LIST"), ErrUnsupportedFormat},
		{"quicktime_mov_disguised_as_mp4", "mov.mp4", "video/mp4", sampleMP4("qt  ", []string{"qt  "}, 1), ErrUnsupportedFormat},
		{"heic_disguised_as_mp4", "iphone.mp4", "video/mp4", sampleMP4("heic", []string{"mif1", "heic"}, 1), ErrUnsupportedFormat},
		{"avif_disguised_as_mp4", "still.mp4", "video/mp4", sampleMP4("avif", []string{"mif1", "avif"}, 1), ErrUnsupportedFormat},
		{"m4a_audio_disguised_as_mp4", "song.mp4", "video/mp4", sampleMP4("M4A ", []string{"M4A ", "isom"}, 1), ErrUnsupportedFormat},
		{"3gp_vetoed_as_mp4", "mobile.mp4", "video/mp4", sampleMP4("3gp5", []string{"isom", "mp41"}, 1), ErrUnsupportedFormat},
		{"truncated_12byte_ftyp", "short.mp4", "video/mp4", []byte{0x00, 0x00, 0x00, 0x0C, 'f', 't', 'y', 'p', 'i', 's', 'o', 'm'}, ErrUnsupportedFormat},
		{"malformed_ftyp_box_size", "badbox.mp4", "video/mp4", []byte{0x00, 0x00, 0x00, 0x08, 'f', 't', 'y', 'p', 'i', 's', 'o', 'm', 0, 0, 0, 0}, ErrUnsupportedFormat},
	}

	for _, factory := range allStoreFactories(t) {
		t.Run(factory.name+"_forged_rejected", func(t *testing.T) {
			store := factory.make(t)
			for _, tc := range forgedCases {
				t.Run(tc.name, func(t *testing.T) {
					_, err := store.Save(ctx, tc.filename, tc.declaredType, tc.payload)
					if !errors.Is(err, tc.wantErr) {
						t.Fatalf("expected error %v for %s, got %v", tc.wantErr, tc.name, err)
					}
				})
			}
		})
	}
}

func TestSizeLimitsImage20MiBAndVideo100MiB(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryAssetStore()

	exactImg := make([]byte, MaxImageBytes)
	copy(exactImg, samplePNG(9))
	if _, err := store.Save(ctx, "exact20m.png", MimePNG, exactImg); err != nil {
		t.Fatalf("expected 20 MiB PNG to succeed, got %v", err)
	}

	oversizeImg := make([]byte, MaxImageBytes+1)
	copy(oversizeImg, sampleJPEG(9))
	if _, err := store.Save(ctx, "over20m.jpg", MimeJPEG, oversizeImg); !errors.Is(err, ErrAssetTooLarge) {
		t.Fatalf("expected ErrAssetTooLarge for 20 MiB + 1 JPEG, got %v", err)
	}

	video25MiB := make([]byte, 25<<20)
	copy(video25MiB, sampleMP4("isom", []string{"mp41"}, 7))
	meta, err := store.Save(ctx, "valid25m.mp4", MimeMP4, video25MiB)
	if err != nil {
		t.Fatalf("expected 25 MiB MP4 to succeed, got %v", err)
	}
	if meta.MimeType != MimeMP4 || meta.SizeBytes != 25<<20 {
		t.Fatalf("unexpected 25 MiB MP4 meta: %+v", meta)
	}

	oversizeVideo := make([]byte, MaxVideoBytes+1)
	copy(oversizeVideo, sampleMP4("mp42", nil, 8))
	if _, err := store.Save(ctx, "over100m.mp4", MimeMP4, oversizeVideo); !errors.Is(err, ErrAssetTooLarge) {
		t.Fatalf("expected ErrAssetTooLarge for 100 MiB + 1 MP4, got %v", err)
	}
}

func TestSHA256DeduplicationAndFilePersistenceAcrossReopen(t *testing.T) {
	ctx := context.Background()
	parentDir := t.TempDir()
	storeDir := filepath.Join(parentDir, "staging")

	store, err := NewFileAssetStore(storeDir)
	if err != nil {
		t.Fatalf("NewFileAssetStore: %v", err)
	}

	img := samplePNG(42)
	first, err := store.Save(ctx, "confidential_first.png", MimePNG, img)
	if err != nil {
		t.Fatalf("first Save: %v", err)
	}
	second, err := store.Save(ctx, "duplicate_copy.html", MimePNG, img)
	if err != nil {
		t.Fatalf("second Save: %v", err)
	}
	if first.AssetID != second.AssetID || first.SHA256 != second.SHA256 {
		t.Fatalf("expected identical asset_id and sha256 on duplicate upload: %+v vs %+v", first, second)
	}
	if second.Filename != "duplicate_copy.png" {
		t.Fatalf("expected canonicalized caller filename without cross-caller leak, got %q", second.Filename)
	}

	entries, err := os.ReadDir(store.BaseDir())
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("expected exactly 2 files (1 blob + 1 meta) after dedup, got %d", len(entries))
	}

	reopened, err := NewFileAssetStore(storeDir)
	if err != nil {
		t.Fatalf("reopen NewFileAssetStore: %v", err)
	}
	loaded, err := reopened.Load(ctx, first.AssetID)
	if err != nil {
		t.Fatalf("Load after reopen: %v", err)
	}
	if !bytes.Equal(loaded.Data, img) || loaded.Meta.AssetID != first.AssetID {
		t.Fatalf("unexpected data after reopen: %+v", loaded.Meta)
	}
}

func TestPathTraversalAndSymlinkProtection(t *testing.T) {
	ctx := context.Background()
	outerDir := t.TempDir()
	secretFile := filepath.Join(outerDir, "secret.txt")
	if err := os.WriteFile(secretFile, []byte("sensitive-host-file"), 0o600); err != nil {
		t.Fatalf("write secret file: %v", err)
	}

	storeDir := filepath.Join(outerDir, "assets")
	store, err := NewFileAssetStore(storeDir)
	if err != nil {
		t.Fatalf("NewFileAssetStore: %v", err)
	}

	traversalFilenames := []string{
		"../../outside.png",
		`..\..\..\windows\system32\pwn.png`,
		"../secret.txt",
		"/etc/passwd",
		"..\x00/evil.png",
		"...",
	}
	for i, badName := range traversalFilenames {
		meta, err := store.Save(ctx, badName, MimePNG, samplePNG(byte(i+10)))
		if err != nil {
			t.Fatalf("Save with untrusted filename %q failed: %v", badName, err)
		}
		if strings.ContainsAny(meta.Filename, `/\`) || strings.Contains(meta.Filename, "..") {
			t.Fatalf("unsanitized filename %q survived in metadata: %q", badName, meta.Filename)
		}
	}

	outerEntries, err := os.ReadDir(outerDir)
	if err != nil {
		t.Fatalf("ReadDir outer: %v", err)
	}
	if len(outerEntries) != 2 {
		t.Fatalf("expected no files escaped into outerDir, found %d entries", len(outerEntries))
	}

	maliciousIDs := []string{
		"",
		"../secret.txt",
		"../../etc/passwd",
		"ast_../../../../etc/passwd",
		"ast_0123456789abcdef0123456/",
		`ast_0123456789abcdef0123456\`,
		"ast_0123456789ABCDEF01234567",
		"ast_short",
		"ast_0123456789abcdef0123456789",
		"ast_0123456789abcdef0123456g",
	}
	for _, id := range maliciousIDs {
		if _, err := store.Stat(ctx, id); !errors.Is(err, ErrInvalidAssetID) {
			t.Fatalf("Stat(%q): expected ErrInvalidAssetID, got %v", id, err)
		}
		if _, err := store.Load(ctx, id); !errors.Is(err, ErrInvalidAssetID) {
			t.Fatalf("Load(%q): expected ErrInvalidAssetID, got %v", id, err)
		}
	}

	validMeta, err := store.Save(ctx, "clean.png", MimePNG, samplePNG(99))
	if err != nil {
		t.Fatalf("Save valid: %v", err)
	}
	blobPath := filepath.Join(store.BaseDir(), validMeta.AssetID+".png")
	if err := os.Remove(blobPath); err != nil {
		t.Fatalf("remove blob: %v", err)
	}
	if err := os.Symlink(secretFile, blobPath); err != nil {
		t.Fatalf("symlink blob: %v", err)
	}
	if _, err := store.Load(ctx, validMeta.AssetID); err == nil {
		t.Fatalf("expected Load to reject symlinked asset payload")
	}
}

func TestConcurrentSaveLoadStatAndMutationIsolation(t *testing.T) {
	ctx := context.Background()

	for _, factory := range allStoreFactories(t) {
		t.Run(factory.name, func(t *testing.T) {
			store := factory.make(t)

			orig := sampleWebP("VP8L", 55)
			callerBuf := bytes.Clone(orig)
			meta, err := store.Save(ctx, "immutable.webp", MimeWebP, callerBuf)
			if err != nil {
				t.Fatalf("Save: %v", err)
			}
			callerBuf[0] = 'X'

			firstLoad, err := store.Load(ctx, meta.AssetID)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if !bytes.Equal(firstLoad.Data, orig) {
				t.Fatalf("mutating caller input corrupted stored bytes")
			}
			firstLoad.Data[0] = 'Z'
			secondLoad, err := store.Load(ctx, meta.AssetID)
			if err != nil {
				t.Fatalf("second Load: %v", err)
			}
			if !bytes.Equal(secondLoad.Data, orig) {
				t.Fatalf("mutating loaded slice corrupted subsequent Load")
			}

			const workers = 32
			var wg sync.WaitGroup
			errCh := make(chan error, workers*3)

			for i := 0; i < workers; i++ {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					payload := sampleJPEG(byte(idx % 6))
					saved, err := store.Save(ctx, fmt.Sprintf("concurrent-%d.jpg", idx), MimeJPEG, payload)
					if err != nil {
						errCh <- fmt.Errorf("worker %d Save: %w", idx, err)
						return
					}
					if _, err := store.Stat(ctx, saved.AssetID); err != nil {
						errCh <- fmt.Errorf("worker %d Stat: %w", idx, err)
						return
					}
					got, err := store.Load(ctx, saved.AssetID)
					if err != nil {
						errCh <- fmt.Errorf("worker %d Load: %w", idx, err)
						return
					}
					if !bytes.Equal(got.Data, payload) {
						errCh <- fmt.Errorf("worker %d payload mismatch", idx)
					}
				}(i)
			}
			wg.Wait()
			close(errCh)

			for err := range errCh {
				t.Fatal(err)
			}
		})
	}
}
