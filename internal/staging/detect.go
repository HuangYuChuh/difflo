package staging

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"net/http"
	"path"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/gabriel-vasile/mimetype"
)

type formatSpec struct {
	maxBytes int64
	ext      string
}

var (
	pngSignature = []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}
	allowedMimes = map[string]formatSpec{
		MimeJPEG: {maxBytes: MaxImageBytes, ext: ".jpg"},
		MimePNG:  {maxBytes: MaxImageBytes, ext: ".png"},
		MimeWebP: {maxBytes: MaxImageBytes, ext: ".webp"},
		MimeMP4:  {maxBytes: MaxVideoBytes, ext: ".mp4"},
		MimeMP3:  {maxBytes: MaxAudioBytes, ext: ".mp3"},
		MimeWAV:  {maxBytes: MaxAudioBytes, ext: ".wav"},
	}
)

// DetectMimeType 根据文件签名识别图片、视频和音频，不信任文件名或请求头。
// Go's http.DetectContentType requires a 14-byte "RIFF....WEBPVP" prefix for WebP and full-box alignment
// for MP4 ftyp brands such as "isom", so explicit RIFF/WEBP and ISO BMFF ftyp brand checks refine it.
func DetectMimeType(data []byte) (string, error) {
	if len(data) == 0 {
		return "", ErrEmptyAsset
	}
	detected := http.DetectContentType(data[:min(len(data), 512)])
	if semi := strings.IndexByte(detected, ';'); semi >= 0 {
		detected = detected[:semi]
	}
	mediaType := strings.TrimSpace(detected)

	switch {
	case mediaType == MimeJPEG && len(data) >= 3 && data[0] == 0xFF && data[1] == 0xD8 && data[2] == 0xFF:
		return MimeJPEG, nil
	case mediaType == MimePNG && bytes.HasPrefix(data, pngSignature):
		return MimePNG, nil
	case hasWebPHeader(data):
		return MimeWebP, nil
	case hasMP4Header(data):
		return MimeMP4, nil
	}
	if len(data) > 44 {
		switch typ := mimetype.Detect(data).String(); typ {
		case MimeMP3, MimeWAV:
			return typ, nil
		}
	}
	return "", ErrUnsupportedFormat
}

// MaxBytesForMime returns the configured byte ceiling for a validated media MIME type.
func MaxBytesForMime(mimeType string) (int64, bool) {
	spec, ok := allowedMimes[mimeType]
	return spec.maxBytes, ok
}

// IsValidAssetID reports whether id strictly matches "ast_" followed by 24 lowercase hex digits.
func IsValidAssetID(id string) bool {
	if len(id) != len(AssetIDPrefix)+assetIDHexLength || !strings.HasPrefix(id, AssetIDPrefix) {
		return false
	}
	for i := len(AssetIDPrefix); i < len(id); i++ {
		c := id[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func hasWebPHeader(data []byte) bool {
	return len(data) >= 12 && bytes.Equal(data[0:4], []byte("RIFF")) && bytes.Equal(data[8:12], []byte("WEBP"))
}

func hasMP4Header(data []byte) bool {
	if len(data) < 16 || !bytes.Equal(data[4:8], []byte("ftyp")) {
		return false
	}
	boxSize := binary.BigEndian.Uint32(data[0:4])
	majorOffset, compatStart, boxEnd := 8, 16, len(data)
	switch {
	case boxSize == 0:
	case boxSize == 1:
		if len(data) < 24 {
			return false
		}
		largeSize := binary.BigEndian.Uint64(data[8:16])
		if largeSize < 24 || largeSize%4 != 0 {
			return false
		}
		majorOffset, compatStart = 16, 24
		if largeSize < uint64(boxEnd) {
			boxEnd = int(largeSize)
		}
	default:
		if boxSize < 16 || boxSize%4 != 0 {
			return false
		}
		if uint64(boxSize) < uint64(boxEnd) {
			boxEnd = int(boxSize)
		}
	}
	switch classifyBMFFBrand(string(data[majorOffset : majorOffset+4])) {
	case -1:
		return false
	case 1:
		return true
	}
	matchedCompat := false
	for off := compatStart; off+4 <= min(boxEnd, 512); off += 4 {
		switch classifyBMFFBrand(string(data[off : off+4])) {
		case -1:
			return false
		case 1:
			matchedCompat = true
		}
	}
	return matchedCompat
}

func classifyBMFFBrand(brand string) int {
	switch brand {
	case "qt  ", "avif", "avis", "heic", "heix", "hevc", "hevx", "mif1", "msf1",
		"M4A ", "M4B ", "M4P ", "m4a ", "m4b ", "m4p ", "f4a ", "f4b ",
		"3gp4", "3gp5", "3gp6", "3g2a", "jp2 ", "jpx ", "crx ":
		return -1
	case "isom", "iso2", "iso3", "iso4", "iso5", "iso6", "mp41", "mp42", "mp71", "avc1", "M4V ", "M4V\x00",
		"mmp4", "msnv", "f4v ", "dash", "ndas", "ndsc", "ndsh", "ndsm", "ndsp", "ndss", "ndxc", "ndxh", "ndxm", "ndxp", "ndxs":
		return 1
	default:
		return 0
	}
}

func sanitizeFilename(raw, canonicalExt string) string {
	var b strings.Builder
	b.Grow(len(raw))
	for _, r := range strings.ReplaceAll(raw, "\\", "/") {
		if r >= 0x20 && r != 0x7f {
			b.WriteRune(r)
		}
	}
	base := strings.TrimLeft(strings.TrimSpace(path.Base(b.String())), ".")
	if base == "" || base == "/" || base == "." || base == ".." {
		return "asset" + canonicalExt
	}
	stem := strings.TrimSpace(strings.TrimSuffix(base, path.Ext(base)))
	stem = strings.TrimLeft(stem, ".")
	if stem == "" {
		stem = "asset"
	}
	maxStem := maxFilenameBytes - len(canonicalExt)
	if len(stem) > maxStem {
		cut := maxStem
		for cut > 0 && !utf8.RuneStart(stem[cut]) {
			cut--
		}
		if stem = strings.TrimSpace(stem[:cut]); stem == "" {
			stem = "asset"
		}
	}
	return stem + canonicalExt
}

func inspectPayload(filename string, data []byte) (AssetMeta, string, error) {
	if len(data) == 0 {
		return AssetMeta{}, "", ErrEmptyAsset
	}
	if int64(len(data)) > MaxVideoBytes {
		return AssetMeta{}, "", fmt.Errorf("%w: %d bytes exceeds maximum %d bytes", ErrAssetTooLarge, len(data), MaxVideoBytes)
	}
	mimeType, err := DetectMimeType(data)
	if err != nil {
		return AssetMeta{}, "", err
	}
	spec, ok := allowedMimes[mimeType]
	if !ok {
		return AssetMeta{}, "", ErrUnsupportedFormat
	}
	if int64(len(data)) > spec.maxBytes {
		return AssetMeta{}, "", fmt.Errorf("%w: %s size %d exceeds limit %d", ErrAssetTooLarge, mimeType, len(data), spec.maxBytes)
	}
	sum := sha256.Sum256(data)
	fullHex := hex.EncodeToString(sum[:])
	return AssetMeta{
		AssetID:   AssetIDPrefix + fullHex[:assetIDHexLength],
		Filename:  sanitizeFilename(filename, spec.ext),
		MimeType:  mimeType,
		SizeBytes: int64(len(data)),
		SHA256:    fullHex,
		CreatedAt: time.Now().UTC(),
	}, spec.ext, nil
}
