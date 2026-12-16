package gateway

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"

	"github.com/HuangYuChuh/difflo/internal/staging"
)

const (
	multipartOverheadBytes int64 = 2 << 20
	jsonAssetOverheadBytes int64 = 5 << 20
	maxMultipartFieldBytes int64 = 64 << 10
	maxMultipartParts      int   = 16
	maxAssetJSONBodyBytes  int64 = ((staging.MaxVideoBytes+2)/3)*4 + jsonAssetOverheadBytes
)

// AssetStore aliases staging.AssetStore so callers can pass staging stores directly into WithAssetStore.
type AssetStore = staging.AssetStore

type AssetMeta = staging.AssetMeta
type AssetData = staging.AssetData

func WithAssetStore(store AssetStore) Option {
	return func(s *Server) {
		s.assets = store
	}
}

type uploadAssetJSONRequest struct {
	Filename    string `json:"filename,omitempty"`
	ContentType string `json:"content_type,omitempty"`
	DataBase64  string `json:"data_base64"`
}

// AssetUploadResponse is returned with 201 Created by POST /v1/media/assets.
type AssetUploadResponse struct {
	AssetID   string `json:"asset_id"`
	Filename  string `json:"filename,omitempty"`
	MimeType  string `json:"mime_type"`
	SizeBytes int64  `json:"size_bytes"`
	SHA256    string `json:"sha256"`
}

func (s *Server) handleUploadAsset(w http.ResponseWriter, r *http.Request) {
	if s.assets == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "service_unavailable", "asset store is not configured")
		return
	}

	var (
		filename   string
		declaredCT string
		payload    []byte
		err        error
	)

	rawCT := strings.TrimSpace(r.Header.Get("Content-Type"))
	if rawCT == "" {
		filename, declaredCT, payload, err = readJSONAssetUpload(w, r)
	} else {
		mediaType, _, parseErr := mime.ParseMediaType(rawCT)
		if parseErr != nil {
			writeAPIError(w, http.StatusBadRequest, "invalid_request", "invalid Content-Type header")
			return
		}
		switch mediaType {
		case "multipart/form-data":
			filename, declaredCT, payload, err = readMultipartAssetUpload(w, r)
		case "application/json":
			filename, declaredCT, payload, err = readJSONAssetUpload(w, r)
		default:
			writeAPIError(w, http.StatusBadRequest, "invalid_request", "Content-Type must be multipart/form-data or application/json")
			return
		}
	}

	if err != nil {
		writeAssetError(w, err)
		return
	}

	meta, err := s.assets.Save(r.Context(), filename, declaredCT, payload)
	if err != nil {
		writeAssetError(w, err)
		return
	}

	writeJSON(w, http.StatusCreated, AssetUploadResponse{
		AssetID:   meta.AssetID,
		Filename:  meta.Filename,
		MimeType:  meta.MimeType,
		SizeBytes: meta.SizeBytes,
		SHA256:    meta.SHA256,
	})
}

func (s *Server) handleDownloadAsset(w http.ResponseWriter, r *http.Request) {
	if s.assets == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "service_unavailable", "asset store is not configured")
		return
	}

	assetID := strings.TrimSpace(r.PathValue("asset_id"))
	data, err := s.assets.Load(r.Context(), assetID)
	if err != nil {
		switch {
		case errors.Is(err, staging.ErrInvalidAssetID):
			writeAPIError(w, http.StatusBadRequest, "invalid_asset_id", "invalid asset_id")
		case errors.Is(err, staging.ErrAssetNotFound):
			writeAPIError(w, http.StatusNotFound, "asset_not_found", "asset not found")
		default:
			writeAPIError(w, http.StatusInternalServerError, "internal_error", "failed to load media asset")
		}
		return
	}

	etag := `"` + data.Meta.SHA256 + `"`
	w.Header().Set("Content-Type", data.Meta.MimeType)
	w.Header().Set("Content-Length", strconv.Itoa(len(data.Data)))
	w.Header().Set("ETag", etag)
	w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
	w.Header().Set("X-Content-Type-Options", "nosniff")

	if inm := strings.TrimSpace(r.Header.Get("If-None-Match")); inm != "" && etagMatches(inm, etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}

	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	_, _ = w.Write(data.Data)
}

func etagMatches(headerVal, etag string) bool {
	if headerVal == "*" {
		return true
	}
	for _, part := range strings.Split(headerVal, ",") {
		candidate := strings.TrimSpace(part)
		candidate = strings.TrimPrefix(candidate, "W/")
		if candidate == etag {
			return true
		}
	}
	return false
}

func readMultipartAssetUpload(w http.ResponseWriter, r *http.Request) (string, string, []byte, error) {
	if r.Body == nil {
		return "", "", nil, fmt.Errorf("%w: empty multipart body", ErrInvalidRequest)
	}
	r.Body = http.MaxBytesReader(w, r.Body, staging.MaxVideoBytes+multipartOverheadBytes)
	defer func() { _ = r.Body.Close() }()

	mr, err := r.MultipartReader()
	if err != nil {
		return "", "", nil, fmt.Errorf("%w: invalid multipart request: %v", ErrInvalidRequest, err)
	}

	var (
		foundFile  bool
		partsSeen  int
		filename   string
		declaredCT string
		data       []byte
	)

	for {
		part, nextErr := mr.NextPart()
		if errors.Is(nextErr, io.EOF) {
			break
		}
		if nextErr != nil {
			var maxErr *http.MaxBytesError
			if errors.As(nextErr, &maxErr) {
				return "", "", nil, errPayloadTooLarge
			}
			return "", "", nil, fmt.Errorf("%w: malformed multipart stream: %v", ErrInvalidRequest, nextErr)
		}

		partsSeen++
		if partsSeen > maxMultipartParts {
			_ = part.Close()
			return "", "", nil, fmt.Errorf("%w: too many multipart fields", ErrInvalidRequest)
		}

		if part.FormName() != "file" {
			n, copyErr := io.Copy(io.Discard, io.LimitReader(part, maxMultipartFieldBytes+1))
			closeErr := part.Close()
			var maxErr *http.MaxBytesError
			if errors.As(copyErr, &maxErr) || errors.As(closeErr, &maxErr) {
				return "", "", nil, errPayloadTooLarge
			}
			if copyErr != nil || closeErr != nil {
				return "", "", nil, fmt.Errorf("%w: failed reading multipart field", ErrInvalidRequest)
			}
			if n > maxMultipartFieldBytes {
				return "", "", nil, fmt.Errorf("%w: non-file multipart field exceeds limit", ErrInvalidRequest)
			}
			continue
		}

		if foundFile {
			_ = part.Close()
			return "", "", nil, fmt.Errorf("%w: duplicate multipart 'file' field", ErrInvalidRequest)
		}
		foundFile = true
		filename = part.FileName()
		declaredCT = part.Header.Get("Content-Type")

		buf, readErr := io.ReadAll(io.LimitReader(part, staging.MaxVideoBytes+1))
		_ = part.Close()
		if readErr != nil {
			var maxErr *http.MaxBytesError
			if errors.As(readErr, &maxErr) {
				return "", "", nil, errPayloadTooLarge
			}
			return "", "", nil, fmt.Errorf("%w: read multipart file: %v", ErrInvalidRequest, readErr)
		}
		if int64(len(buf)) > staging.MaxVideoBytes {
			return "", "", nil, errPayloadTooLarge
		}
		data = buf
	}

	if !foundFile {
		return "", "", nil, fmt.Errorf("%w: multipart 'file' field is required", ErrInvalidRequest)
	}
	return filename, declaredCT, data, nil
}

func readJSONAssetUpload(w http.ResponseWriter, r *http.Request) (string, string, []byte, error) {
	var req uploadAssetJSONRequest
	if err := decodeJSONBody(w, r, maxAssetJSONBodyBytes, &req, true); err != nil {
		return "", "", nil, err
	}
	decoded, err := decodeBase64Payload(req.DataBase64)
	if err != nil {
		return "", "", nil, err
	}
	if int64(len(decoded)) > staging.MaxVideoBytes {
		return "", "", nil, errPayloadTooLarge
	}
	return req.Filename, req.ContentType, decoded, nil
}

func decodeBase64Payload(raw string) ([]byte, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, staging.ErrEmptyAsset
	}
	decoded, err := base64.StdEncoding.DecodeString(trimmed)
	if err != nil && !strings.ContainsRune(trimmed, '=') {
		decoded, err = base64.RawStdEncoding.DecodeString(trimmed)
	}
	if err != nil {
		return nil, fmt.Errorf("%w: invalid data_base64 encoding", ErrInvalidRequest)
	}
	return decoded, nil
}

func writeAssetError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, errPayloadTooLarge), errors.Is(err, staging.ErrAssetTooLarge):
		writeAPIError(w, http.StatusRequestEntityTooLarge, "asset_too_large", err.Error())
	case errors.Is(err, staging.ErrEmptyAsset):
		writeAPIError(w, http.StatusBadRequest, "empty_asset", err.Error())
	case errors.Is(err, staging.ErrUnsupportedFormat):
		writeAPIError(w, http.StatusBadRequest, "unsupported_media_format", err.Error())
	case errors.Is(err, ErrInvalidRequest):
		writeAPIError(w, http.StatusBadRequest, "invalid_request", err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		writeAPIError(w, http.StatusGatewayTimeout, "gateway_timeout", "asset upload timed out")
	case errors.Is(err, context.Canceled):
		writeAPIError(w, http.StatusRequestTimeout, "request_canceled", "request was canceled")
	default:
		writeServiceError(w, err)
	}
}
