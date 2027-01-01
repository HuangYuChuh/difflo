package gateway

import (
	"embed"
	"io/fs"
	"mime"
	"net/http"
	"path"
	"strings"
)

//go:embed consoleweb/*
var consoleWebFS embed.FS

// WithFlowConsoleService wires the Flow local web console backend into the HTTP gateway.
func WithFlowConsoleService(svc FlowConsoleService) Option {
	return func(s *Server) {
		s.flowConsole = svc
	}
}

func (s *Server) registerConsoleRoutes() {
	s.mux.HandleFunc("GET /{$}", s.handleConsoleIndex)
	s.mux.HandleFunc("GET /console", s.handleConsoleIndex)
	s.mux.HandleFunc("GET /console/", s.handleConsoleIndex)
	s.mux.HandleFunc("GET /console/assets/{asset_path...}", s.handleConsoleAsset)

	s.mux.HandleFunc("GET /console/api/meta", s.handleConsoleMeta)
	s.mux.HandleFunc("GET /console/api/flow/accounts", s.handleListFlowAccounts)
	s.mux.HandleFunc("POST /console/api/flow/accounts", s.handleImportFlowAccount)
	s.mux.HandleFunc("POST /console/api/flow/accounts/batch-import", s.handleBatchImportFlowAccounts)
	s.mux.HandleFunc("GET /console/api/flow/accounts/export", s.handleExportFlowAccounts)
	s.mux.HandleFunc("PATCH /console/api/flow/accounts/{account_id}", s.handleUpdateFlowAccount)
	s.mux.HandleFunc("PUT /console/api/flow/accounts/{account_id}", s.handleUpdateFlowAccount)
	s.mux.HandleFunc("POST /console/api/flow/accounts/{account_id}/enable", s.handleEnableFlowAccount)
	s.mux.HandleFunc("POST /console/api/flow/accounts/{account_id}/disable", s.handleDisableFlowAccount)
	s.mux.HandleFunc("DELETE /console/api/flow/accounts/{account_id}", s.handleDeleteFlowAccount)
	s.registerKlingConsoleRoutes()
	s.registerConsoleTestPageRoutes()
	s.registerKlingTestPageRoutes()
	s.registerConsoleLogRoutes()
	s.registerConsoleCaptchaStatusRoutes()
}

func setConsoleSecurityHeaders(w http.ResponseWriter) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Referrer-Policy", "no-referrer")
}

func (s *Server) handleConsoleIndex(w http.ResponseWriter, _ *http.Request) {
	data, err := fs.ReadFile(consoleWebFS, "consoleweb/index.html")
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "internal_error", "console index asset is unavailable")
		return
	}
	setConsoleSecurityHeaders(w)
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (s *Server) handleConsoleAsset(w http.ResponseWriter, r *http.Request) {
	rawPath := strings.TrimSpace(r.PathValue("asset_path"))
	if rawPath == "" || strings.Contains(rawPath, "\\") {
		http.NotFound(w, r)
		return
	}
	cleaned := strings.TrimPrefix(path.Clean("/"+rawPath), "/")
	if cleaned == "" || cleaned == "." || strings.HasPrefix(cleaned, "..") || cleaned == "index.html" {
		http.NotFound(w, r)
		return
	}

	target := "consoleweb/" + cleaned
	info, err := fs.Stat(consoleWebFS, target)
	if err != nil || info.IsDir() {
		http.NotFound(w, r)
		return
	}
	data, err := fs.ReadFile(consoleWebFS, target)
	if err != nil {
		http.NotFound(w, r)
		return
	}

	contentType := consoleAssetContentType(cleaned)
	setConsoleSecurityHeaders(w)
	w.Header().Set("Content-Type", contentType)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func consoleAssetContentType(filename string) string {
	ext := strings.ToLower(path.Ext(filename))
	switch ext {
	case ".css":
		return "text/css; charset=utf-8"
	case ".js":
		return "text/javascript; charset=utf-8"
	case ".svg":
		return "image/svg+xml"
	case ".json":
		return "application/json; charset=utf-8"
	default:
		if ct := mime.TypeByExtension(ext); ct != "" {
			return ct
		}
		return "application/octet-stream"
	}
}

type consoleNavSection struct {
	ID        string `json:"id"`
	Label     string `json:"label"`
	Active    bool   `json:"active"`
	Available bool   `json:"available"`
}

func (s *Server) handleConsoleMeta(w http.ResponseWriter, _ *http.Request) {
	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusOK, map[string]any{
		"service":      "difflo",
		"version":      s.Version,
		"auth_enabled": s.HasAPIToken(),
		"providers":    []string{"flow", "kling"},
		"sections": []consoleNavSection{
			{ID: "accounts", Label: "Flow Accounts", Active: true, Available: true},
			{ID: "kling", Label: "Kling Accounts", Active: false, Available: true},
			{ID: "playground", Label: "Test Generation", Active: false, Available: true},
			{ID: "logs", Label: "Request Logs", Active: false, Available: true},
		},
	})
}
