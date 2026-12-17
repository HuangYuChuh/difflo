package mcpclient

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"strings"

	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	// MaxMCPResponseBytes 限制单次 MCP JSON 或 SSE 响应流最大读取字节数（8 MiB）。
	MaxMCPResponseBytes = 8 << 20
)

type jsonRPCRequest struct {
	JSONRPC string         `json:"jsonrpc"`
	ID      *int64         `json:"id,omitempty"`
	Method  string         `json:"method"`
	Params  map[string]any `json:"params,omitempty"`
}

type jsonRPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *struct {
		Code    int             `json:"code"`
		Message string          `json:"message"`
		Data    json.RawMessage `json:"data,omitempty"`
	} `json:"error,omitempty"`
}

var errResponseTooLarge = errors.New("mcp response exceeded 8 MiB limit")

type byteLimitReader struct {
	r         io.Reader
	remaining int64
}

func (l *byteLimitReader) Read(p []byte) (int, error) {
	if l.remaining <= 0 {
		var probe [1]byte
		n, err := l.r.Read(probe[:])
		if n > 0 {
			return 0, errResponseTooLarge
		}
		return 0, err
	}
	if int64(len(p)) > l.remaining {
		p = p[:l.remaining]
	}
	n, err := l.r.Read(p)
	l.remaining -= int64(n)
	return n, err
}

func parseDualModalRPCResponse(body io.ReadCloser, contentType string, expectedID int64) (jsonRPCResponse, error) {
	defer func() { _ = body.Close() }()

	limited := &byteLimitReader{r: body, remaining: MaxMCPResponseBytes}
	mediaType, _, _ := mime.ParseMediaType(contentType)

	switch strings.ToLower(strings.TrimSpace(mediaType)) {
	case "text/event-stream":
		return parseSSEStream(limited, body, expectedID)
	case "", "application/json":
		raw, err := readBoundedBytes(limited)
		if err != nil {
			return jsonRPCResponse{}, err
		}
		return parseJSONResponse(raw)
	default:
		br := bufio.NewReaderSize(limited, 4096)
		firstNonSpace, peekErr := peekFirstNonSpaceByte(br)
		if peekErr != nil {
			if errors.Is(peekErr, errResponseTooLarge) {
				return jsonRPCResponse{}, fmt.Errorf("%w: %s", ErrInvalidMCPResponse, peekErr.Error())
			}
			return jsonRPCResponse{}, fmt.Errorf("%w: empty response body", ErrInvalidMCPResponse)
		}
		if firstNonSpace == '{' || firstNonSpace == '[' {
			raw, err := readBoundedBytes(br)
			if err != nil {
				return jsonRPCResponse{}, err
			}
			return parseJSONResponse(raw)
		}
		return parseSSEStream(br, body, expectedID)
	}
}

func peekFirstNonSpaceByte(br *bufio.Reader) (byte, error) {
	for {
		b, err := br.ReadByte()
		if err != nil {
			return 0, err
		}
		switch b {
		case ' ', '\t', '\r', '\n':
			continue
		default:
			_ = br.UnreadByte()
			return b, nil
		}
	}
}

func readBoundedBytes(r io.Reader) ([]byte, error) {
	raw, err := io.ReadAll(r)
	if err != nil {
		if errors.Is(err, errResponseTooLarge) {
			return nil, fmt.Errorf("%w: %s", ErrInvalidMCPResponse, err.Error())
		}
		return nil, fmt.Errorf("%w: read response: %s", ErrInvalidMCPResponse, vault.Redact(err.Error()))
	}
	return raw, nil
}

func parseJSONResponse(body []byte) (jsonRPCResponse, error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return jsonRPCResponse{}, fmt.Errorf("%w: empty response body", ErrInvalidMCPResponse)
	}
	var rpcResp jsonRPCResponse
	if err := json.Unmarshal(trimmed, &rpcResp); err != nil {
		return jsonRPCResponse{}, fmt.Errorf("%w: %s", ErrInvalidMCPResponse, vault.Redact(err.Error()))
	}
	return rpcResp, nil
}

func parseSSEStream(r io.Reader, closer io.Closer, expectedID int64) (jsonRPCResponse, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), MaxMCPResponseBytes)

	var (
		eventName     string
		dataLines     []string
		fallbackError *jsonRPCResponse
	)

	flushFrame := func() (*jsonRPCResponse, error) {
		if len(dataLines) == 0 {
			eventName = ""
			return nil, nil
		}
		rawData := strings.TrimSpace(strings.Join(dataLines, "\n"))
		dataLines = dataLines[:0]
		curEvent := eventName
		eventName = ""

		if rawData == "" || rawData == "[DONE]" {
			return nil, nil
		}
		if curEvent != "" && curEvent != "message" {
			return nil, nil
		}

		var candidate jsonRPCResponse
		if err := json.Unmarshal([]byte(rawData), &candidate); err != nil {
			return nil, fmt.Errorf("%w: decode sse frame: %s", ErrInvalidMCPResponse, vault.Redact(err.Error()))
		}

		if isNullOrEmptyRPCID(candidate.ID) {
			if candidate.Error != nil && strings.TrimSpace(candidate.Method) == "" {
				cp := candidate
				fallbackError = &cp
			}
			return nil, nil
		}

		if candidate.Error == nil && len(bytes.TrimSpace(candidate.Result)) == 0 {
			return nil, nil
		}

		if matchesRPCID(candidate.ID, expectedID) {
			if closer != nil {
				_ = closer.Close()
			}
			return &candidate, nil
		}
		return nil, nil
	}

	for scanner.Scan() {
		line := strings.TrimRight(scanner.Text(), "\r")
		if line == "" {
			matched, err := flushFrame()
			if err != nil {
				return jsonRPCResponse{}, err
			}
			if matched != nil {
				return *matched, nil
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		field, val, hasColon := strings.Cut(line, ":")
		if !hasColon {
			continue
		}
		val = strings.TrimPrefix(val, " ")
		switch field {
		case "event":
			eventName = val
		case "data":
			dataLines = append(dataLines, val)
		}
	}
	if err := scanner.Err(); err != nil {
		return jsonRPCResponse{}, fmt.Errorf("%w: scan sse stream: %s", ErrInvalidMCPResponse, vault.Redact(err.Error()))
	}
	matched, err := flushFrame()
	if err != nil {
		return jsonRPCResponse{}, err
	}
	if matched != nil {
		return *matched, nil
	}
	if fallbackError != nil {
		return *fallbackError, nil
	}
	return jsonRPCResponse{}, fmt.Errorf("%w: no matching json-rpc response frame found in sse stream", ErrInvalidMCPResponse)
}

func isNullOrEmptyRPCID(rawID json.RawMessage) bool {
	trimmed := strings.TrimSpace(string(rawID))
	return trimmed == "" || trimmed == "null"
}

func matchesRPCID(rawID json.RawMessage, expected int64) bool {
	if isNullOrEmptyRPCID(rawID) {
		return false
	}
	var num int64
	if err := json.Unmarshal(rawID, &num); err == nil {
		return num == expected
	}
	var str string
	if err := json.Unmarshal(rawID, &str); err == nil {
		return str == fmt.Sprintf("%d", expected)
	}
	return false
}
