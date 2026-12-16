package gateway

import (
	"encoding/json"
	"log"
	"net/http"
	"time"
)

// Server 是 Difflo 的本地与自托管 HTTP 网关入口。
type Server struct {
	Addr    string
	Version string
	mux     *http.ServeMux
}

// NewServer 初始化 HTTP 路由与基础健康检查端点。
func NewServer(addr, version string) *Server {
	s := &Server{
		Addr:    addr,
		Version: version,
		mux:     http.NewServeMux(),
	}
	s.registerRoutes()
	return s
}

func (s *Server) registerRoutes() {
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"status":  "ok",
			"service": "difflo",
			"version": s.Version,
			"time":    time.Now().UTC().Format(time.RFC3339),
		})
	})

	s.mux.HandleFunc("POST /v1/media/jobs", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusNotImplemented, map[string]any{
			"error":   "not_implemented",
			"message": "job submission pipeline awaits first provider adapter binding",
		})
	})
}

// Handler 返回供标准 http.Server 与 httptest 使用的处理器。
func (s *Server) Handler() http.Handler {
	return s.mux
}

// ListenAndServe 启动网关监听。
func (s *Server) ListenAndServe() error {
	srv := &http.Server{
		Addr:              s.Addr,
		Handler:           s.mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	return srv.ListenAndServe()
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	body, err := json.Marshal(payload)
	if err != nil {
		log.Printf("difflo gateway marshal response error: %v", err)
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusInternalServerError)
		if _, werr := w.Write([]byte(`{"error":"internal_encode_error","message":"failed to encode response"}` + "\n")); werr != nil {
			log.Printf("difflo gateway write fallback response error: %v", werr)
		}
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if _, err := w.Write(append(body, '\n')); err != nil {
		log.Printf("difflo gateway write response error: %v", err)
	}
}
